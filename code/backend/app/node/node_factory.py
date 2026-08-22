"""Execução auditável de um agente com a LLM escolhida para este node."""

from __future__ import annotations

import asyncio
import inspect
import json
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from operator import add
from typing import Annotated, Any
from uuid import UUID, uuid5

from jsonschema import Draft202012Validator, SchemaError
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage
from langgraph.graph import MessagesState

from app.agents import PromptComposer
from app.core.tracing import tracer
from app.domain import (
    AgentVersion,
    InputPolicy,
    LLMConfigVersion,
    NodeExecution,
    NodeStatus,
    NodeVersion,
    TokenUsage,
    UsageSource,
    utc_now,
)
from app.routing import escopo_a_partir_do_estado

_tracer = tracer(__name__)


def _sum_usage(left: TokenUsage | dict[str, Any], right: TokenUsage | dict[str, Any]) -> TokenUsage:
    left_usage = left if isinstance(left, TokenUsage) else TokenUsage.model_validate(left)
    right_usage = right if isinstance(right, TokenUsage) else TokenUsage.model_validate(right)
    return left_usage.plus(right_usage)


def _merge_visits(left: dict[str, int], right: dict[str, int]) -> dict[str, int]:
    result = dict(left)
    for key, value in right.items():
        result[key] = max(result.get(key, 0), value)
    return result


def _logical_or(left: bool, right: bool) -> bool:
    return left or right


class NodeState(MessagesState):
    user_input: str
    pipeline_run_id: UUID | None
    responses: Annotated[list[NodeExecution], add]
    usage: Annotated[TokenUsage, _sum_usage]
    node_visits: Annotated[dict[str, int], _merge_visits]
    cancel_requested: bool
    failed: Annotated[bool, _logical_or]
    route: str | None
    context: dict[str, Any]
    pipeline_started_at: datetime
    max_duration_seconds: float
    max_total_tokens: int | None
    resume_next_nodes: list[str] | None
    #: Desfecho nomeado gravado por um estado terminal.
    desfecho: dict[str, Any] | None


#: Estado como o LangGraph o entrega às ações e aos roteadores.
#:
#: A anotação de tipo de um callable registrado no grafo NÃO é decorativa: o LangGraph
#: usa ``get_type_hints`` para descobrir o schema de leitura e **filtra** o estado por
#: ele. Anotar com ``NodeState`` — que é fechado nos canais de plataforma — faz os
#: canais declarados pela pipeline desaparecerem silenciosamente do estado que o
#: roteador recebe, e a condição avalia contra ``None``.
#:
#: ``NodeState`` continua sendo o contrato de plataforma; este alias é o que atravessa
#: a fronteira do LangGraph.
EstadoDeExecucao = dict[str, Any]


NodeAction = Callable[[EstadoDeExecucao], dict[str, Any]]
AsyncNodeAction = Callable[[EstadoDeExecucao], Awaitable[dict[str, Any]]]


class InvocationCancelledError(RuntimeError):
    """Raised when the worker's cooperative cancellation signal is set."""


@dataclass(frozen=True)
class Node:
    name: str
    definition: NodeVersion
    agent: AgentVersion | None
    llm_config: LLMConfigVersion | None
    action: NodeAction
    async_action: AsyncNodeAction


class NodeFactory:
    @staticmethod
    def create(
        *,
        name: str | None = None,
        agent: AgentVersion,
        llm: BaseChatModel,
        llm_config: LLMConfigVersion | None = None,
        input_policy: InputPolicy | str = InputPolicy.INCLUDE,
        context_prompt: str | None = None,
        constant_trigger: str | None = None,
        timeout_seconds: float = 60,
        node_id: str | None = None,
        version: int = 1,
        reads: Sequence[str] = (),
        writes: str | None = None,
        max_visits: int | None = None,
        on_visits_exceeded: str | None = None,
    ) -> Node:
        node_name = name or agent.name
        config = llm_config or _infer_llm_config(llm, node_name)
        definition = NodeVersion(
            partition_id=agent.partition_id,
            node_id=node_id or node_name,
            version=version,
            name=node_name,
            agent_id=agent.agent_id,
            agent_version=agent.version,
            llm_config_id=config.llm_config_id,
            llm_config_version=config.version,
            input_policy=input_policy,
            context_prompt=context_prompt,
            constant_trigger=constant_trigger,
            timeout_seconds=timeout_seconds,
            reads=list(reads),
            writes=writes,
            max_visits=max_visits,
            on_visits_exceeded=on_visits_exceeded,
        )

        def execute(state: EstadoDeExecucao) -> dict[str, Any]:
            return asyncio.run(_execute_node(definition, agent, config, llm, state))

        async def execute_async(state: EstadoDeExecucao) -> dict[str, Any]:
            return await _execute_node(definition, agent, config, llm, state)

        return Node(node_name, definition, agent, config, execute, execute_async)


async def _execute_node(
    node: NodeVersion,
    agent: AgentVersion,
    config: LLMConfigVersion,
    llm: BaseChatModel,
    state: NodeState,
) -> dict[str, Any]:
    visit_no = state.get("node_visits", {}).get(node.name, 0) + 1
    execution_seq = _execution_sequence(state, node.name, visit_no)
    limit_error = _limit_error(state)
    if limit_error:
        now = utc_now()
        failed = _record(
            node=node,
            agent=agent,
            config=config,
            state=state,
            execution_seq=execution_seq,
            visit_no=visit_no,
            attempt=1,
            prompt=[],
            started_at=now,
            finished_at=now,
            status=NodeStatus.FAILED,
            error=limit_error,
        )
        await _notify_finished(state, failed)
        return _state_update(node.name, [failed], [], failed=True, visit_no=visit_no)
    if state.get("cancel_requested", False) or _cancel_is_set(state):
        now = utc_now()
        cancelled = _record(
            node=node,
            agent=agent,
            config=config,
            state=state,
            execution_seq=execution_seq,
            visit_no=visit_no,
            attempt=1,
            prompt=[],
            started_at=now,
            finished_at=now,
            status=NodeStatus.CANCELLED,
            error="Cancelamento solicitado antes da chamada à LLM",
        )
        await _notify_finished(state, cancelled)
        return _state_update(node.name, [cancelled], [], failed=False, visit_no=visit_no)

    previous = list(state.get("messages", []))
    user_input = state.get("user_input")
    base_messages = PromptComposer.compose(
        agent,
        node,
        user_input=user_input,
        previous_messages=previous,
        canais=escopo_a_partir_do_estado(state) if node.reads else None,
    )
    current_messages = base_messages
    first_attempt = 1
    resume_attempt = _resume_attempt(state, node.name, visit_no)
    if resume_attempt is not None:
        last_attempt = int(resume_attempt.get("last_attempt", 0))
        first_attempt = last_attempt + 1
        if first_attempt > agent.retry_policy.max_attempts:
            raise ValueError(
                f"Retry de {node.name} não possui tentativas restantes após {last_attempt}"
            )
        raw = resume_attempt.get("raw_response")
        errors = resume_attempt.get("schema_errors") or [
            resume_attempt.get("error")
            or resume_attempt.get("retry_reason")
            or "erro desconhecido"
        ]
        current_messages = _retry_messages(base_messages, raw, errors)
    attempts: list[NodeExecution] = []
    answer_message: BaseMessage | None = None

    for attempt_no in range(first_attempt, agent.retry_policy.max_attempts + 1):
        started_at = utc_now()
        prompt_snapshot = PromptComposer.serialize(current_messages)
        node_execution_id = _execution_id(
            state.get("pipeline_run_id"), node, visit_no, attempt_no
        )
        raw_response: str | None = None
        parsed: Any = None
        schema_errors: list[str] = []
        usage = TokenUsage()
        provider_request_id: str | None = None
        provider_model_version: str | None = None
        retry_reason: str | None = None
        error: str | None = None
        try:
            await _notify_started(
                state,
                {
                    "node_execution_id": node_execution_id,
                    "pipeline_run_id": state.get("pipeline_run_id"),
                    "execution_seq": execution_seq,
                    "attempt": attempt_no,
                    "visit": visit_no,
                    "node": node.name,
                    "node_id": node.node_id,
                    "node_version": node.version,
                    "agent": agent.name,
                    "agent_id": agent.agent_id,
                    "agent_version": agent.version,
                    "llm_config_id": config.llm_config_id,
                    "llm_config_version": config.version,
                    "provider": config.provider.value,
                    "model": config.model,
                    "prompt": prompt_snapshot,
                    "user_input_included": node.input_policy is InputPolicy.INCLUDE,
                    "started_at": started_at,
                },
            )
            effective_timeout = _effective_timeout_seconds(state, node.timeout_seconds)
            with _tracer.start_as_current_span(
                "llm.invoke",
                attributes={
                    "pipeline.run.id": str(state.get("pipeline_run_id") or ""),
                    "node.id": node.node_id,
                    "node.name": node.name,
                    "agent.id": agent.agent_id,
                    "llm.provider": config.provider.value,
                    "llm.model": config.model,
                    "node.attempt": attempt_no,
                },
            ) as span:
                response, invocation_outcome = await _ainvoke_audited(
                    llm,
                    current_messages,
                    timeout_seconds=effective_timeout,
                    cancel_event=state.get("context", {}).get("_cancel_event"),
                    waiting_callback=state.get("context", {}).get("_on_attempt_waiting"),
                    waiting_payload={
                        "node_execution_id": node_execution_id,
                        "pipeline_run_id": state.get("pipeline_run_id"),
                        "node": node.name,
                        "node_id": node.node_id,
                        "attempt": attempt_no,
                        "visit": visit_no,
                    },
                    late_result_grace_seconds=float(
                        state.get("context", {}).get("_late_result_grace_seconds", 1.0)
                    ),
                )
                span.set_attribute("llm.outcome", invocation_outcome or "returned")
                if response is not None:
                    traced_usage = _extract_usage(response)
                    span.set_attribute("llm.usage.input_tokens", traced_usage.input_tokens)
                    span.set_attribute("llm.usage.output_tokens", traced_usage.output_tokens)
            finished_at = utc_now()
            if response is not None:
                raw_response = _content_to_text(response.content)
                usage = _extract_usage(response)
                provider_request_id = _provider_request_id(response)
                provider_model_version = _provider_model(response)
                parsed, retry_reason, schema_errors = _validate_response(
                    raw_response, agent.response_schema
                )
                status = (
                    NodeStatus.COMPLETED
                    if retry_reason is None
                    else NodeStatus.INVALID_RESPONSE
                )
            else:
                status = NodeStatus.FAILED
                retry_reason = None
                error = "Resultado tardio indisponível apó o período de auditoria"
            if invocation_outcome == "cancelled":
                status = NodeStatus.CANCELLED
                retry_reason = None
                error = "Resultado tardio descartado apó solicitação de cancelamento"
            elif invocation_outcome == "timeout":
                status = NodeStatus.FAILED
                retry_reason = None
                error = f"Node excedeu o timeout de {node.timeout_seconds:.3f}s"
        except Exception as exc:  # provider errors must become auditable attempts
            finished_at = utc_now()
            retry_reason = (
                None if isinstance(exc, InvocationCancelledError) else "provider_error"
            )
            error = f"{type(exc).__name__}: {exc}"
            status = (
                NodeStatus.CANCELLED
                if isinstance(exc, InvocationCancelledError)
                else NodeStatus.FAILED
            )

        if state.get("cancel_requested", False):
            status = NodeStatus.CANCELLED
            error = "Resultado descartado porque o cancelamento foi solicitado"

        consumed = state.get("usage", TokenUsage()).total_tokens
        consumed += sum(item.usage.total_tokens for item in attempts) + usage.total_tokens
        max_total_tokens = state.get("max_total_tokens")
        if max_total_tokens is not None and consumed > max_total_tokens:
            status = NodeStatus.FAILED
            retry_reason = None
            error = f"Limite total de tokens excedido: {consumed} > {max_total_tokens}"

        duration_error = _duration_error(state, finished_at)
        if duration_error:
            status = NodeStatus.FAILED
            retry_reason = None
            error = duration_error

        record = _record(
            node=node,
            agent=agent,
            config=config,
            state=state,
            execution_seq=execution_seq,
            visit_no=visit_no,
            attempt=attempt_no,
            prompt=prompt_snapshot,
            started_at=started_at,
            finished_at=finished_at,
            status=status,
            usage=usage,
            raw_response=raw_response,
            answer=parsed,
            schema_errors=schema_errors,
            provider_request_id=provider_request_id,
            provider_model_version=provider_model_version,
            error=error,
            node_execution_id=node_execution_id,
            retry_reason=retry_reason,
            retryable=(
                retry_reason in agent.retry_policy.retry_on
                and attempt_no < agent.retry_policy.max_attempts
                and status not in {NodeStatus.CANCELLED, NodeStatus.COMPLETED}
            ),
        )
        attempts.append(record)
        await _notify_finished(state, record)

        if status is NodeStatus.COMPLETED:
            answer_message = AIMessage(content=json.dumps(parsed, ensure_ascii=False))
            break
        if status is NodeStatus.CANCELLED:
            break
        if retry_reason not in agent.retry_policy.retry_on:
            break
        if attempt_no < agent.retry_policy.max_attempts:
            current_messages = _retry_messages(
                base_messages,
                raw_response,
                schema_errors or [error or retry_reason or "erro desconhecido"],
            )

    failed = answer_message is None and attempts[-1].status not in {NodeStatus.CANCELLED}
    canal = node.writes if not failed else None
    return _state_update(
        node.name,
        attempts,
        [answer_message] if answer_message else [],
        failed=failed,
        visit_no=visit_no,
        canal_escrito=canal,
        valor_do_canal=attempts[-1].answer if canal else None,
    )


def _record(
    *,
    node: NodeVersion,
    agent: AgentVersion | None,
    config: LLMConfigVersion | None,
    state: NodeState,
    execution_seq: int,
    visit_no: int,
    attempt: int,
    prompt: list[dict[str, Any]],
    started_at: datetime,
    finished_at: datetime,
    status: NodeStatus,
    usage: TokenUsage | None = None,
    raw_response: str | None = None,
    answer: Any = None,
    schema_errors: list[str] | None = None,
    provider_request_id: str | None = None,
    provider_model_version: str | None = None,
    error: str | None = None,
    node_execution_id: UUID | None = None,
    retry_reason: str | None = None,
    retryable: bool = False,
) -> NodeExecution:
    pipeline_run_id = state.get("pipeline_run_id")
    execution_id = node_execution_id or _execution_id(
        pipeline_run_id, node, visit_no, attempt
    )
    return NodeExecution(
        **({"node_execution_id": execution_id} if execution_id is not None else {}),
        pipeline_run_id=pipeline_run_id,
        execution_seq=execution_seq,
        visit_no=visit_no,
        iteration_no=visit_no,
        attempt=attempt,
        node=node.name,
        node_version=node.version,
        # Estados determinísticos não têm agente nem provedor. A linha de auditoria
        # continua uniforme, e `provider="interno"` deixa explícito que nenhum modelo
        # foi chamado — em vez de fingir um provedor que não existiu.
        agent=agent.name if agent is not None else node.name,
        agent_version=agent.version if agent is not None else node.version,
        provider=config.provider.value if config is not None else "interno",
        model=config.model if config is not None else node.node_kind.value,
        prompt=prompt,
        user_input_included=node.input_policy is InputPolicy.INCLUDE,
        raw_response=raw_response,
        answer=answer,
        schema_errors=schema_errors or [],
        usage=usage or TokenUsage(),
        queued_at=started_at,
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=max(0, int((finished_at - started_at).total_seconds() * 1000)),
        status=status,
        provider_request_id=provider_request_id,
        provider_model_version=provider_model_version,
        error=error,
        retry_reason=retry_reason,
        retryable=retryable,
    )


def _resume_attempt(
    state: NodeState, node_name: str, visit_no: int
) -> dict[str, Any] | None:
    entries = state.get("context", {}).get("_resume_attempts", {})
    if not isinstance(entries, dict):
        return None
    value = entries.get(f"{node_name}:{visit_no}")
    return value if isinstance(value, dict) else None


def _retry_messages(
    base_messages: list[BaseMessage], raw_response: Any, errors: list[Any]
) -> list[BaseMessage]:
    return [
        *base_messages,
        AIMessage(content=str(raw_response or "")),
        HumanMessage(
            content=(
                "A resposta anterior é inválida. Corrija-a e retorne somente JSON. "
                + "; ".join(str(error) for error in errors)
            )
        ),
    ]


def _limit_error(state: NodeState) -> str | None:
    if state.get("failed", False):
        return "Pipeline interrompida porque um node anterior falhou"
    max_total_tokens = state.get("max_total_tokens")
    usage = state.get("usage", TokenUsage())
    if max_total_tokens is not None and usage.total_tokens >= max_total_tokens:
        return f"Limite total de tokens atingido: {usage.total_tokens} >= {max_total_tokens}"
    return _duration_error(state, utc_now())


def _duration_error(state: NodeState, now: datetime) -> str | None:
    started_at = state.get("pipeline_started_at")
    max_duration_seconds = state.get("max_duration_seconds")
    if started_at is None or max_duration_seconds is None:
        return None
    elapsed = (now - started_at).total_seconds()
    if elapsed >= max_duration_seconds:
        return (
            "Limite de duração da pipeline atingido: "
            f"{elapsed:.3f}s >= {max_duration_seconds:.3f}s"
        )
    return None


def _effective_timeout_seconds(state: NodeState, node_timeout_seconds: float) -> float:
    started_at = state.get("pipeline_started_at")
    max_duration_seconds = state.get("max_duration_seconds")
    if started_at is None or max_duration_seconds is None:
        return node_timeout_seconds
    remaining = max_duration_seconds - (utc_now() - started_at).total_seconds()
    return max(0.001, min(node_timeout_seconds, remaining))


def _execution_id(
    pipeline_run_id: UUID | None,
    node: NodeVersion,
    visit_no: int,
    attempt: int,
) -> UUID | None:
    if pipeline_run_id is None:
        return None
    return uuid5(
        pipeline_run_id,
        f"{node.node_id}:{node.version}:{visit_no}:{attempt}",
    )


def _execution_sequence(state: NodeState, node_name: str, visit_no: int) -> int:
    context = state.get("context", {})
    indexes = context.get("_node_sequence_index", {})
    count = int(context.get("_node_sequence_count", 0) or 0)
    index = int(indexes.get(node_name, 0) or 0) if isinstance(indexes, dict) else 0
    if count > 0 and 1 <= index <= count:
        return (visit_no - 1) * count + index
    return sum(state.get("node_visits", {}).values()) + 1


async def _ainvoke_audited(
    llm: BaseChatModel,
    messages: list[BaseMessage],
    *,
    timeout_seconds: float,
    cancel_event: Any = None,
    waiting_callback: Any = None,
    waiting_payload: dict[str, Any] | None = None,
    late_result_grace_seconds: float = 1.0,
) -> tuple[BaseMessage | None, str | None]:
    if late_result_grace_seconds < 0:
        raise ValueError("late_result_grace_seconds não pode ser negativo")
    task = asyncio.create_task(llm.ainvoke(messages))
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    late_deadline: float | None = None
    outcome: str | None = None
    while True:
        remaining = deadline - loop.time()
        poll_seconds = 0.1 if outcome is not None else min(0.1, max(0.001, remaining))
        done, _ = await asyncio.wait({task}, timeout=poll_seconds)
        if done:
            if outcome is None and cancel_event is not None and cancel_event.is_set():
                outcome = "cancelled"
            elif outcome is None and loop.time() >= deadline:
                outcome = "timeout"
            return await task, outcome
        if outcome is None and cancel_event is not None and cancel_event.is_set():
            outcome = "cancelled"
        elif outcome is None and loop.time() >= deadline:
            outcome = "timeout"
        if outcome is not None and late_deadline is None:
            late_deadline = loop.time() + late_result_grace_seconds
            if waiting_callback is not None:
                payload = {
                    **(waiting_payload or {}),
                    "reason": outcome,
                    "occurred_at": utc_now(),
                }
                await _call_hook(waiting_callback, payload)
                waiting_callback = None
        if outcome is not None and late_deadline is not None and loop.time() >= late_deadline:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            return None, outcome


async def _notify_started(state: NodeState, payload: dict[str, Any]) -> None:
    callback = state.get("context", {}).get("_on_attempt_started")
    if callback is not None:
        await _call_hook(callback, payload)


async def _notify_finished(state: NodeState, attempt: NodeExecution) -> None:
    callback = state.get("context", {}).get("_on_attempt_finished")
    if callback is not None:
        await _call_hook(callback, attempt)


async def _call_hook(callback: Any, value: Any) -> None:
    result = callback(value)
    if inspect.isawaitable(result):
        await result


def _cancel_is_set(state: NodeState) -> bool:
    event = state.get("context", {}).get("_cancel_event")
    return bool(event is not None and event.is_set())


def _state_update(
    node_name: str,
    attempts: list[NodeExecution],
    messages: list[BaseMessage],
    *,
    failed: bool,
    visit_no: int,
    canal_escrito: str | None = None,
    valor_do_canal: Any = None,
) -> dict[str, Any]:
    usage = TokenUsage()
    for attempt in attempts:
        usage = usage.plus(attempt.usage)
    update: dict[str, Any] = {
        "messages": messages,
        "responses": attempts,
        "usage": usage,
        "node_visits": {node_name: visit_no},
        "failed": failed,
    }
    if canal_escrito is not None:
        # O reducer declarado para o canal decide como este valor se combina com o que
        # já estava lá; aqui só declaramos a escrita.
        update[canal_escrito] = valor_do_canal
    return update


def _validate_response(raw: str, schema: dict[str, Any]) -> tuple[Any, str | None, list[str]]:
    try:
        parsed = json.loads(_strip_json_fence(raw))
    except json.JSONDecodeError as exc:
        return None, "invalid_json", [str(exc)]
    validator = Draft202012Validator(schema)
    errors = sorted(validator.iter_errors(parsed), key=lambda value: list(value.path))
    if errors:
        formatted = [
            f"{'/'.join(map(str, error.path)) or '$'}: {error.message}" for error in errors
        ]
        return parsed, "schema_validation_error", formatted
    return parsed, None, []


def validate_schema(schema: dict[str, Any]) -> None:
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError(f"JSON Schema inválido: {exc.message}") from exc


def _strip_json_fence(value: str) -> str:
    stripped = value.strip()
    match = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", stripped, flags=re.DOTALL | re.IGNORECASE)
    return match.group(1) if match else stripped


def _content_to_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = [item.get("text", "") if isinstance(item, dict) else str(item) for item in content]
        return "".join(parts)
    return str(content)


def _extract_usage(response: BaseMessage) -> TokenUsage:
    metadata = getattr(response, "usage_metadata", None) or {}
    response_metadata = getattr(response, "response_metadata", None) or {}
    input_tokens = metadata.get("input_tokens", response_metadata.get("prompt_eval_count", 0))
    output_tokens = metadata.get("output_tokens", response_metadata.get("eval_count", 0))
    total_tokens = metadata.get("total_tokens", input_tokens + output_tokens)
    has_usage = (
        bool(metadata)
        or "prompt_eval_count" in response_metadata
        or "eval_count" in response_metadata
    )
    return TokenUsage(
        input_tokens=input_tokens or 0,
        output_tokens=output_tokens or 0,
        total_tokens=total_tokens or 0,
        source=UsageSource.PROVIDER if has_usage else UsageSource.UNAVAILABLE,
    )


def _provider_request_id(response: BaseMessage) -> str | None:
    metadata = getattr(response, "response_metadata", None) or {}
    return metadata.get("request_id") or metadata.get("id")


def _provider_model(response: BaseMessage) -> str | None:
    metadata = getattr(response, "response_metadata", None) or {}
    return metadata.get("model_name") or metadata.get("model")


def _infer_llm_config(llm: BaseChatModel, node_name: str) -> LLMConfigVersion:
    model = (
        getattr(llm, "model", None)
        or getattr(llm, "model_name", None)
        or getattr(llm, "_llm_type", "unknown")
    )
    llm_type = getattr(llm, "_llm_type", "unknown")
    if "fake" in llm_type:
        provider = "fake"
    elif "anthropic" in llm_type:
        provider = "anthropic"
    else:
        provider = "ollama"
    return LLMConfigVersion(
        llm_config_id=f"{node_name}_{model}",
        name=str(model),
        provider=provider,
        model=str(model),
    )
