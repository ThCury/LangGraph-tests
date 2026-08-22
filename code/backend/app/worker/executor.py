"""Worker duravel com hooks de auditoria, checkpoint e retomada por subgrafo."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Iterable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from langchain_core.messages import (
    AIMessage,
    BaseMessage,
    message_to_dict,
    messages_from_dict,
)

from app.application.commands import RunPipelineCommand
from app.application.configuration.catalog import Catalog, build_pipeline
from app.application.errors import PayloadTooLargeError, StaleWorkerError
from app.application.models import AttemptRecord, EventRecord, LeaseRecord, RunRecord
from app.application.ports import RunStore
from app.core.metrics import (
    active_pipeline_runs,
    llm_tokens_total,
    node_attempts_total,
    pipeline_run_duration_seconds,
    pipeline_runs_total,
)
from app.core.settings import Settings
from app.domain import (
    AgentVersion,
    LLMConfigVersion,
    NodeExecution,
    NodeKind,
    NodeStatus,
    PipelineEdge,
    PipelineStatus,
    PipelineVersion,
    TokenUsage,
)
from app.pipeline import Pipeline
from app.routing import (
    condicao_satisfeita,
    escopo_a_partir_do_estado,
    redirecionar_por_visitas,
)

logger = logging.getLogger(__name__)
_TERMINAL = {
    PipelineStatus.COMPLETED,
    PipelineStatus.FAILED,
    PipelineStatus.CANCELLED,
}


class PipelineWorker:
    def __init__(
        self,
        catalog: Catalog,
        store: RunStore,
        settings: Settings,
        *,
        worker_id: str,
    ) -> None:
        self.catalog = catalog
        self.store = store
        self.settings = settings
        self.worker_id = worker_id

    async def handle(self, command: RunPipelineCommand) -> None:
        run = await self.store.get_run(command.partition_id, command.pipeline_run_id)
        if run is None:
            raise RuntimeError(f"Run nao encontrada: {command.pipeline_run_id}")
        if run.status in _TERMINAL:
            await self._reconcile_terminal_run(run)
            return

        lease = await self._acquire_or_wait(run)
        if lease is None:
            return
        lease_box = [lease]
        lost_lease = asyncio.Event()
        cancel_signal = asyncio.Event()
        heartbeat = asyncio.create_task(
            self._heartbeat(run.partition_id, run.pipeline_run_id, lease_box, lost_lease)
        )
        cancellation = asyncio.create_task(
            self._watch_cancellation(run, cancel_signal, lost_lease)
        )
        active_pipeline_runs.inc()
        try:
            if not await self.store.set_event_fence(
                run.partition_id, run.pipeline_run_id, lease.fence_token
            ):
                raise StaleWorkerError("Fence token rejeitado")
            run = await self._required_run(run)
            if run.status in _TERMINAL:
                return
            events = await _all_events(self.store, run)
            if await self._repair_terminal_event(run, events, lease.fence_token):
                return
            if run.status is PipelineStatus.CANCELLING:
                await self._finish_cancelled(run, lease.fence_token)
                return
            await self._execute(
                run,
                lease.fence_token,
                lost_lease,
                cancel_signal,
                events,
            )
        except StaleWorkerError:
            logger.warning(
                "worker_fenced",
                extra={"pipeline_run_id": str(run.pipeline_run_id)},
            )
        except Exception as exc:
            logger.exception(
                "pipeline_execution_failed",
                extra={"pipeline_run_id": str(run.pipeline_run_id)},
            )
            if _is_transient_execution_error(exc):
                raise
            # Se ate a gravacao do estado failed falhar, propague: o comando nao
            # pode ser confirmado como processado com seguranca.
            await self._finish_failed(run, lease.fence_token, exc)
        finally:
            cancel_signal.set()
            heartbeat.cancel()
            cancellation.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat
            with suppress(asyncio.CancelledError):
                await cancellation
            with suppress(Exception):
                await self.store.release_lease(
                    run.partition_id, run.pipeline_run_id, lease_box[0]
                )
            active_pipeline_runs.dec()

    async def _execute(
        self,
        run: RunRecord,
        fence_token: int,
        lost_lease: asyncio.Event,
        cancel_signal: asyncio.Event,
        events: list[EventRecord],
    ) -> None:
        started_at = run.started_at or datetime.now(UTC)
        if run.status is PipelineStatus.QUEUED:
            started_event = next(
                (event for event in events if event.type == "pipeline_started"),
                None,
            )
            if started_event is None:
                started_event = await self.store.append_event(
                    run.partition_id,
                    run.pipeline_run_id,
                    "pipeline_started",
                    {
                        "pipeline_id": run.pipeline_id,
                        "pipeline_version": run.pipeline_version,
                        "worker_id": self.worker_id,
                    },
                    fence_token,
                )
            changed = await self.store.transition_run(
                run.partition_id,
                run.pipeline_run_id,
                PipelineStatus.QUEUED.value,
                PipelineStatus.RUNNING.value,
                current_nodes=set(),
                started_at=started_at,
                fence_token=fence_token,
            )
            if not changed:
                current = await self._required_run(run)
                if current.status is PipelineStatus.CANCELLING:
                    await self._finish_cancelled(current, fence_token)
                    return
                if current.status is not PipelineStatus.RUNNING:
                    raise StaleWorkerError("Run alterada antes de iniciar")
            await self._project_usage(run, TokenUsage(), started_event.event_seq, fence_token)
            run = await self._required_run(run)
        elif not any(event.type == "pipeline_resumed" for event in events[-10:]):
            await self.store.append_event(
                run.partition_id,
                run.pipeline_run_id,
                "pipeline_resumed",
                {"worker_id": self.worker_id},
                fence_token,
            )

        runtime_catalog = _catalog_from_snapshot(run)
        full_pipeline = build_pipeline(runtime_catalog, run.pipeline_id, run.pipeline_version)
        tracker = await ExecutionTracker.create(
            run=run,
            catalog=runtime_catalog,
            pipeline=full_pipeline,
            store=self.store,
            settings=self.settings,
            fence_token=fence_token,
            cancel_signal=cancel_signal,
            events=events,
        )
        if tracker.terminal_status:
            await self._finish_from_graph_state(run, fence_token, tracker)
            return

        if tracker.next_nodes is not None:
            if not tracker.next_nodes:
                tracker.graph_complete = True
                await self._finish_from_graph_state(run, fence_token, tracker)
                return

        while True:
            checkpoint_before = tracker.checkpoint_seq
            value = tracker.runtime_input(run.input)
            iterator = full_pipeline.astream(
                value,
                pipeline_run_id=run.pipeline_run_id,
                stream_mode="updates",
            )
            try:
                async for update in iterator:
                    if lost_lease.is_set():
                        raise StaleWorkerError("Heartbeat do lease falhou")
                    if isinstance(update, dict):
                        await tracker.on_graph_update(update)
                    current = await self._required_run(run)
                    if current.status is PipelineStatus.CANCELLING:
                        cancel_signal.set()
                        await self._finish_cancelled(
                            current, fence_token, usage=tracker.usage
                        )
                        return
                    if tracker.failed:
                        break
            finally:
                close = getattr(iterator, "aclose", None)
                if close is not None:
                    with suppress(Exception):
                        await close()
            if tracker.failed or tracker.cancelled or not tracker.next_nodes:
                break
            if tracker.checkpoint_seq == checkpoint_before:
                tracker.failed = True
                tracker.failure_error = (
                    "Grafo terminou sem avancar a fronteira duravel: "
                    + ", ".join(sorted(tracker.next_nodes))
                )
                tracker.next_nodes = set()
                await tracker.save_checkpoint(next_nodes=set())
                break

        tracker.graph_complete = True
        await tracker.save_checkpoint(next_nodes=set(), graph_complete=True)
        await self._finish_from_graph_state(run, fence_token, tracker)

    async def _finish_from_graph_state(
        self, run: RunRecord, fence_token: int, tracker: ExecutionTracker
    ) -> None:
        current = await self._required_run(run)
        if current.status is PipelineStatus.CANCELLING or tracker.cancelled:
            await self._finish_cancelled(current, fence_token, usage=tracker.usage)
        elif tracker.failed:
            await self._finish_failed(
                current,
                fence_token,
                RuntimeError(
                    tracker.failure_error or "Um ou mais nodes falharam"
                ),
                usage=tracker.usage,
            )
        else:
            await self._finish_completed(current, fence_token, tracker.usage)

    async def _finish_completed(
        self, run: RunRecord, fence_token: int, usage: TokenUsage
    ) -> None:
        current = await self._required_run(run)
        if current.status is PipelineStatus.CANCELLING:
            await self._finish_cancelled(current, fence_token, usage=usage)
            return
        if current.status is PipelineStatus.COMPLETED:
            await self._reconcile_terminal_run(current)
            return
        now = datetime.now(UTC)
        duration = _duration_ms(current, now)
        changed = await self.store.transition_run(
            current.partition_id,
            current.pipeline_run_id,
            current.status.value,
            PipelineStatus.COMPLETED.value,
            current_nodes=set(),
            finished_at=now,
            duration_ms=duration,
            fence_token=fence_token,
        )
        if not changed:
            latest = await self._required_run(current)
            if latest.status is PipelineStatus.CANCELLING:
                await self._finish_cancelled(latest, fence_token, usage=usage)
                return
            if latest.status is not PipelineStatus.COMPLETED:
                raise StaleWorkerError("Nao foi possivel projetar pipeline_completed")
        event = await _ensure_terminal_event(
            self.store,
            current,
            fence_token,
            "pipeline_completed",
            {"usage": usage.model_dump(mode="json"), "duration_ms": duration},
        )
        await self._project_usage(current, usage, event.event_seq, fence_token)
        await self._save_terminal_checkpoint(
            current, fence_token, PipelineStatus.COMPLETED, usage
        )
        pipeline_runs_total.labels(status=PipelineStatus.COMPLETED.value).inc()
        pipeline_run_duration_seconds.observe(duration / 1000)

    async def _reconcile_terminal_run(self, run: RunRecord) -> None:
        """Completa a auditoria se um processo antigo projetou o status cedo demais."""

        if not await self.store.set_event_fence(
            run.partition_id, run.pipeline_run_id, run.fence_token
        ):
            raise StaleWorkerError("Fence terminal rejeitado durante reconciliacao")
        attempts = await self.store.list_attempts(
            run.partition_id, run.pipeline_run_id
        )
        usage = _sum_attempt_usage(attempts)
        if usage.total_tokens < run.usage.total_tokens:
            usage = run.usage
        event_type = _STATUS_TO_EVENT[run.status]
        data: dict[str, Any] = {
            "duration_ms": run.duration_ms or 0,
            "usage": usage.model_dump(mode="json"),
            "recovered": True,
        }
        if run.error:
            data["error"] = run.error
        event = await _ensure_terminal_event(
            self.store,
            run,
            run.fence_token,
            event_type,
            data,
        )
        await self._project_usage(run, usage, event.event_seq, run.fence_token)
        checkpoint = await self.store.latest_checkpoint(
            run.partition_id, run.pipeline_run_id
        )
        state = (checkpoint or {}).get("state", {})
        if not state.get("terminal") or state.get("status") != run.status.value:
            await self._save_terminal_checkpoint(
                run, run.fence_token, run.status, usage
            )

    async def _finish_cancelled(
        self,
        run: RunRecord,
        fence_token: int,
        *,
        usage: TokenUsage | None = None,
    ) -> None:
        current = await self._required_run(run)
        if current.status in _TERMINAL:
            await self._reconcile_terminal_run(current)
            return
        values = usage or current.usage
        existing = await _all_events(self.store, current)
        if not any(event.type == "pipeline_cancelling" for event in existing):
            await self.store.append_event(
                current.partition_id,
                current.pipeline_run_id,
                "pipeline_cancelling",
                {"worker_id": self.worker_id},
                fence_token,
            )
        now = datetime.now(UTC)
        duration = _duration_ms(current, now)
        changed = await self.store.transition_run(
            current.partition_id,
            current.pipeline_run_id,
            current.status.value,
            PipelineStatus.CANCELLED.value,
            current_nodes=set(),
            finished_at=now,
            duration_ms=duration,
            fence_token=fence_token,
        )
        if not changed:
            latest = await self._required_run(current)
            if latest.status is not PipelineStatus.CANCELLED:
                raise StaleWorkerError("Cancelamento projetado por outro worker")
        event = await _ensure_terminal_event(
            self.store,
            current,
            fence_token,
            "pipeline_cancelled",
            {"duration_ms": duration, "usage": values.model_dump(mode="json")},
        )
        await self._project_usage(current, values, event.event_seq, fence_token)
        await self._save_terminal_checkpoint(
            current, fence_token, PipelineStatus.CANCELLED, values
        )
        pipeline_runs_total.labels(status=PipelineStatus.CANCELLED.value).inc()
        pipeline_run_duration_seconds.observe(duration / 1000)

    async def _finish_failed(
        self,
        run: RunRecord,
        fence_token: int,
        error: Exception,
        *,
        usage: TokenUsage | None = None,
    ) -> None:
        current = await self._required_run(run)
        if current.status in _TERMINAL:
            await self._reconcile_terminal_run(current)
            return
        if current.status is PipelineStatus.CANCELLING:
            await self._finish_cancelled(current, fence_token, usage=usage)
            return
        values = usage or current.usage
        now = datetime.now(UTC)
        duration = _duration_ms(current, now)
        detail = {"type": type(error).__name__, "message": str(error)[:8192]}
        changed = await self.store.transition_run(
            current.partition_id,
            current.pipeline_run_id,
            current.status.value,
            PipelineStatus.FAILED.value,
            current_nodes=set(),
            finished_at=now,
            duration_ms=duration,
            error=detail,
            fence_token=fence_token,
        )
        if not changed:
            latest = await self._required_run(current)
            if latest.status is PipelineStatus.CANCELLING:
                await self._finish_cancelled(latest, fence_token, usage=values)
                return
            if latest.status is not PipelineStatus.FAILED:
                raise StaleWorkerError("Nao foi possivel projetar pipeline_failed")
        event = await _ensure_terminal_event(
            self.store,
            current,
            fence_token,
            "pipeline_failed",
            {"error": detail, "duration_ms": duration},
        )
        await self._project_usage(current, values, event.event_seq, fence_token)
        await self._save_terminal_checkpoint(
            current, fence_token, PipelineStatus.FAILED, values
        )
        pipeline_runs_total.labels(status=PipelineStatus.FAILED.value).inc()
        pipeline_run_duration_seconds.observe(duration / 1000)

    async def _repair_terminal_event(
        self,
        run: RunRecord,
        events: list[EventRecord],
        fence_token: int,
    ) -> bool:
        terminal = next(
            (event for event in reversed(events) if event.type in _EVENT_TO_STATUS),
            None,
        )
        if terminal is None:
            return False
        target = _EVENT_TO_STATUS[terminal.type]
        current = await self._required_run(run)
        if current.status is target:
            await self._reconcile_terminal_run(current)
            return True
        if current.status is PipelineStatus.CANCELLING:
            return False
        now = terminal.occurred_at
        duration = int(terminal.data.get("duration_ms") or _duration_ms(current, now))
        changed = await self.store.transition_run(
            current.partition_id,
            current.pipeline_run_id,
            current.status.value,
            target.value,
            current_nodes=set(),
            finished_at=now,
            duration_ms=duration,
            error=terminal.data.get("error"),
            fence_token=fence_token,
        )
        if not changed:
            latest = await self._required_run(current)
            if latest.status is PipelineStatus.CANCELLING:
                attempts = await self.store.list_attempts(
                    current.partition_id, current.pipeline_run_id
                )
                await self._finish_cancelled(
                    latest,
                    fence_token,
                    usage=_sum_attempt_usage(attempts),
                )
                return True
            if latest.status in _TERMINAL:
                await self._reconcile_terminal_run(latest)
                return True
            return False
        attempts = await self.store.list_attempts(
            current.partition_id, current.pipeline_run_id
        )
        usage = _sum_attempt_usage(attempts)
        await self._project_usage(current, usage, terminal.event_seq, fence_token)
        await self._save_terminal_checkpoint(current, fence_token, target, usage)
        return True

    async def _save_terminal_checkpoint(
        self,
        run: RunRecord,
        fence_token: int,
        status: PipelineStatus,
        usage: TokenUsage,
    ) -> None:
        latest = await self.store.latest_checkpoint(run.partition_id, run.pipeline_run_id)
        latest_state = (latest or {}).get("state", {})
        if (
            latest_state.get("terminal")
            and latest_state.get("status") == status.value
        ):
            return
        checkpoint_seq = int((latest or {}).get("checkpoint_seq", 0)) + 1
        await self.store.save_checkpoint(
            run.partition_id,
            run.pipeline_run_id,
            checkpoint_seq,
            {
                "schema_version": 1,
                "terminal": True,
                "status": status.value,
                "usage": usage.model_dump(mode="json"),
            },
            set(),
            fence_token,
        )

    async def _project_usage(
        self,
        run: RunRecord,
        usage: TokenUsage,
        event_sequence: int,
        fence_token: int,
    ) -> None:
        await self.store.update_totals(
            run.partition_id,
            run.pipeline_run_id,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            total_tokens=usage.total_tokens,
            token_source=usage.source.value,
            last_event_seq=event_sequence,
            fence_token=fence_token,
        )

    async def _acquire_or_wait(self, run: RunRecord) -> LeaseRecord | None:
        while True:
            current = await self._required_run(run)
            if current.status in _TERMINAL:
                return None
            lease = await self.store.acquire_lease(
                current.partition_id,
                current.pipeline_run_id,
                self.worker_id,
                self.settings.worker_lease_seconds,
            )
            if lease is not None:
                return lease
            # Mantem a mensagem sem ACK ate o proprietario terminar ou o lease
            # expirar; assim um crash nao deixa uma run sem novo comando.
            await asyncio.sleep(min(1.0, self.settings.worker_heartbeat_seconds))

    async def _required_run(self, run: RunRecord) -> RunRecord:
        current = await self.store.get_run(run.partition_id, run.pipeline_run_id)
        if current is None:
            raise RuntimeError("Run nao encontrada durante a execucao")
        return current

    async def _heartbeat(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        lease_box: list[LeaseRecord],
        lost_lease: asyncio.Event,
    ) -> None:
        interval = min(
            self.settings.worker_heartbeat_seconds,
            max(1, self.settings.worker_lease_seconds // 2),
        )
        while True:
            await asyncio.sleep(interval)
            renewed = await self.store.renew_lease(
                partition_id,
                pipeline_run_id,
                lease_box[0],
                self.settings.worker_lease_seconds,
            )
            if renewed is None:
                lost_lease.set()
                return
            lease_box[0] = renewed

    async def _watch_cancellation(
        self,
        run: RunRecord,
        cancel_signal: asyncio.Event,
        lost_lease: asyncio.Event,
    ) -> None:
        while not cancel_signal.is_set():
            if lost_lease.is_set():
                cancel_signal.set()
                return
            current = await self.store.get_run(run.partition_id, run.pipeline_run_id)
            if current is None or current.status in {
                PipelineStatus.CANCELLING,
                PipelineStatus.CANCELLED,
            }:
                cancel_signal.set()
                return
            await asyncio.sleep(0.1)


@dataclass
class ExecutionTracker:
    run: RunRecord
    catalog: Catalog
    pipeline: Pipeline
    store: RunStore
    settings: Settings
    fence_token: int
    cancel_signal: asyncio.Event
    usage: TokenUsage = field(default_factory=TokenUsage)
    responses: list[NodeExecution] = field(default_factory=list)
    messages: list[BaseMessage] = field(default_factory=list)
    pending_superstep_messages: dict[str, BaseMessage] = field(default_factory=dict)
    node_visits: dict[str, int] = field(default_factory=dict)
    #: Canais de estado declarados pela pipeline, na visão durável do worker.
    #:
    #: Sem eles, `_routing_state` não vê `decisao`/`produto`/`parecer` e uma condição
    #: como `decisao.resultado == true` avalia FALSO aqui e VERDADEIRO no grafo. O
    #: sintoma não é um erro de roteamento: o grafo vai para o desfecho certo, o worker
    #: grava outra fronteira, reinvoca o grafo e a máquina roda de novo em círculo.
    canais: dict[str, Any] = field(default_factory=dict)
    current_nodes: set[str] = field(default_factory=set)
    seen_attempts: set[tuple[str, int, int]] = field(default_factory=set)
    started_events: set[UUID] = field(default_factory=set)
    finished_events: set[UUID] = field(default_factory=set)
    usage_events: set[UUID] = field(default_factory=set)
    checkpoint_seq: int = 0
    next_nodes: set[str] | None = None
    failed: bool = False
    failure_error: str | None = None
    limit_event_recorded: bool = False
    iteration_limit_event_recorded: bool = False
    iteration_limit_exceeded: bool = False
    payload_event_recorded: bool = False
    cancelled: bool = False
    graph_complete: bool = False
    terminal_status: PipelineStatus | None = None
    last_checkpoint_execution_id: UUID | None = None
    expected_superstep_nodes: set[str] = field(default_factory=set)
    completed_superstep_nodes: set[str] = field(default_factory=set)
    pending_next_nodes: set[str] = field(default_factory=set)
    join_arrivals: dict[str, set[str]] = field(default_factory=dict)
    join_fired: set[str] = field(default_factory=set)
    # Retomadas de retry sao reconstruidas das tentativas imutaveis, e nao do
    # checkpoint. Assim o raw/schema error necessario ao prompt corretivo nao
    # vaza para o estado serializado e um crash antes do proximo retry continua
    # exatamente em N+1.
    resume_attempts: dict[str, dict[str, Any]] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @classmethod
    async def create(
        cls,
        *,
        run: RunRecord,
        catalog: Catalog,
        pipeline: Pipeline,
        store: RunStore,
        settings: Settings,
        fence_token: int,
        cancel_signal: asyncio.Event,
        events: list[EventRecord],
    ) -> ExecutionTracker:
        tracker = cls(
            run=run,
            catalog=catalog,
            pipeline=pipeline,
            store=store,
            settings=settings,
            fence_token=fence_token,
            cancel_signal=cancel_signal,
            current_nodes=set(run.current_nodes),
        )
        tracker.started_events = {
            event.node_execution_id
            for event in events
            if event.type == "node_started" and event.node_execution_id is not None
        }
        tracker.finished_events = {
            event.node_execution_id
            for event in events
            if event.type in {"node_completed", "node_failed"}
            and event.node_execution_id is not None
        }
        tracker.usage_events = {
            event.node_execution_id
            for event in events
            if event.type == "usage_updated" and event.node_execution_id is not None
        }
        budget_event_exists = any(
            event.type == "pipeline_limit_exceeded"
            and event.data.get("kind") in {None, "max_total_tokens"}
            for event in events
        )
        tracker.limit_event_recorded = budget_event_exists
        tracker.iteration_limit_event_recorded = any(
            event.type == "pipeline_limit_exceeded"
            and event.data.get("kind") == "max_iterations"
            for event in events
        )
        tracker.payload_event_recorded = any(
            event.type == "pipeline_payload_exceeded" for event in events
        )
        attempts = await store.list_attempts(run.partition_id, run.pipeline_run_id)
        persisted_usage = TokenUsage()
        for attempt in attempts:
            tracker.seen_attempts.add((attempt.node_id, attempt.visit, attempt.attempt))
            persisted_usage = persisted_usage.plus(attempt.usage)
        tracker.usage = persisted_usage
        # Repara o crash entre a escrita imutavel da tentativa e seus eventos.
        # Os IDs de tentativa sao deterministicos, portanto a reconciliacao nao
        # duplica contabilizacao nem exige repetir o provider.
        for attempt in attempts:
            if attempt.node_execution_id not in tracker.started_events:
                event = await store.append_event(
                    run.partition_id,
                    run.pipeline_run_id,
                    "node_started",
                    {
                        "node": attempt.node,
                        "node_id": attempt.node_id,
                        "attempt": attempt.attempt,
                        "visit": attempt.visit,
                        "recovered": True,
                    },
                    fence_token,
                    node_execution_id=attempt.node_execution_id,
                )
                tracker.started_events.add(attempt.node_execution_id)
                await tracker._project_usage(event.event_seq)
            if attempt.node_execution_id not in tracker.finished_events:
                event_type = (
                    "node_completed"
                    if attempt.status == NodeStatus.COMPLETED.value
                    else "node_failed"
                )
                event = await store.append_event(
                    run.partition_id,
                    run.pipeline_run_id,
                    event_type,
                    {
                        "node": attempt.node,
                        "node_id": attempt.node_id,
                        "attempt": attempt.attempt,
                        "visit": attempt.visit,
                        "status": attempt.status,
                        "answer": attempt.answer,
                        "usage": attempt.usage.model_dump(mode="json"),
                        "recovered": True,
                    },
                    fence_token,
                    node_execution_id=attempt.node_execution_id,
                )
                tracker.finished_events.add(attempt.node_execution_id)
                await tracker._project_usage(event.event_seq)
            if attempt.node_execution_id not in tracker.usage_events:
                event = await store.append_event(
                    run.partition_id,
                    run.pipeline_run_id,
                    "usage_updated",
                    {"usage": persisted_usage.model_dump(mode="json"), "recovered": True},
                    fence_token,
                    node_execution_id=attempt.node_execution_id,
                )
                tracker.usage_events.add(attempt.node_execution_id)
                await tracker._project_usage(event.event_seq)
        checkpoint = await store.latest_checkpoint(run.partition_id, run.pipeline_run_id)
        if checkpoint:
            tracker.checkpoint_seq = int(checkpoint.get("checkpoint_seq", 0))
            state = checkpoint.get("state", {})
            tracker.terminal_status = (
                PipelineStatus(state["status"])
                if state.get("terminal") and state.get("status")
                else None
            )
            tracker.graph_complete = bool(state.get("graph_complete", False))
            tracker.next_nodes = set(checkpoint.get("next_nodes", []))
            tracker.failed = bool(state.get("failed", False))
            tracker.failure_error = state.get("failure_error")
            tracker.iteration_limit_exceeded = bool(
                state.get("iteration_limit_exceeded", False)
            )
            tracker.cancelled = bool(state.get("cancelled", False))
            tracker.expected_superstep_nodes = set(
                state.get("expected_superstep_nodes", [])
            )
            tracker.completed_superstep_nodes = set(
                state.get("completed_superstep_nodes", [])
            )
            tracker.pending_next_nodes = set(state.get("pending_next_nodes", []))
            tracker.join_arrivals = {
                str(target): set(sources)
                for target, sources in state.get("join_arrivals", {}).items()
            }
            tracker.join_fired = set(state.get("join_fired", []))
            tracker.node_visits = {
                str(key): int(value)
                for key, value in state.get("node_visits", {}).items()
            }
            # Checkpoint gravado antes desta versão não tem a chave: `.get` devolve {} e a
            # retomada segue sem canais, sem exigir migração de dados.
            tracker.canais = dict(state.get("canais") or {})
            tracker.responses = [
                NodeExecution.model_validate(item) for item in state.get("responses", [])
            ]
            tracker.messages = messages_from_dict(state.get("messages", []))
            tracker.pending_superstep_messages = {
                str(name): messages_from_dict([message])[0]
                for name, message in state.get(
                    "pending_superstep_messages", {}
                ).items()
            }
            if state.get("usage"):
                checkpoint_usage = TokenUsage.model_validate(state["usage"])
                if checkpoint_usage.total_tokens >= persisted_usage.total_tokens:
                    tracker.usage = checkpoint_usage
        if not tracker.expected_superstep_nodes:
            tracker.expected_superstep_nodes = set(
                tracker.next_nodes
                if tracker.next_nodes is not None
                else pipeline.definition.entry_nodes
            )
        recovered = False
        if tracker.terminal_status is None:
            recovered = tracker._recover_persisted_attempts(attempts)
        if tracker.iteration_limit_exceeded:
            await tracker._record_iteration_limit(
                tracker.last_checkpoint_execution_id
            )
        token_limit = pipeline.definition.limits.max_total_tokens
        if token_limit is not None and tracker.usage.total_tokens > token_limit:
            tracker.failed = True
            tracker.cancel_signal.set()
            tracker.next_nodes = set()
            tracker.pending_next_nodes.clear()
            tracker.failure_error = (
                f"Limite total de tokens excedido: "
                f"{tracker.usage.total_tokens} > {token_limit}"
            )
            if not budget_event_exists:
                event = await store.append_event(
                    run.partition_id,
                    run.pipeline_run_id,
                    "pipeline_limit_exceeded",
                    {
                        "kind": "max_total_tokens",
                        "limit": token_limit,
                        "usage": tracker.usage.model_dump(mode="json"),
                        "error": tracker.failure_error,
                        "recovered": True,
                    },
                    fence_token,
                )
                tracker.limit_event_recorded = True
                await tracker._project_usage(event.event_seq)
            recovered = True
        if recovered:
            await store.transition_run(
                run.partition_id,
                run.pipeline_run_id,
                PipelineStatus.RUNNING.value,
                PipelineStatus.RUNNING.value,
                current_nodes=tracker.current_nodes,
                fence_token=fence_token,
            )
            await tracker.save_checkpoint(next_nodes=tracker.next_nodes or set())
        return tracker

    def runtime_input(self, original: Any) -> dict[str, Any]:
        if isinstance(original, dict):
            supplied = dict(original)
            if "prompt" not in supplied and "user_input" not in supplied:
                supplied["user_input"] = json.dumps(original, ensure_ascii=False)
        else:
            supplied = {
                "user_input": original
                if isinstance(original, str)
                else json.dumps(original, ensure_ascii=False)
            }
        user_context = supplied.get("context", {})
        if not isinstance(user_context, dict):
            user_context = {}
        supplied.update(
            {
                **self.canais,
                "messages": self.messages,
                "responses": self.responses,
                "usage": self.usage,
                "node_visits": self.node_visits,
                "failed": self.failed,
                "resume_next_nodes": (
                    sorted(self.next_nodes) if self.next_nodes is not None else None
                ),
                "pipeline_started_at": (
                    self.run.started_at or self.run.created_at
                ),
                "context": {
                    **user_context,
                    "_resume_attempts": dict(self.resume_attempts),
                    "_cancel_event": self.cancel_signal,
                    "_on_attempt_started": self.on_attempt_started,
                    "_on_attempt_finished": self.on_attempt_finished,
                    "_on_attempt_waiting": self.on_attempt_waiting,
                    "_late_result_grace_seconds": (
                        self.settings.late_result_grace_seconds
                    ),
                },
            }
        )
        return supplied

    def _routing_state(self) -> dict[str, Any]:
        supplied = dict(self.run.input) if isinstance(self.run.input, dict) else {}
        supplied["user_input"] = supplied.get(
            "user_input",
            supplied.get(
                "prompt",
                self.run.input if isinstance(self.run.input, str) else "",
            ),
        )
        supplied.update(
            {
                **self.canais,
                "messages": self.messages,
                "responses": self.responses,
                "usage": self.usage,
                "node_visits": self.node_visits,
                "failed": self.failed,
                "cancel_requested": self.cancelled,
            }
        )
        return supplied

    async def on_attempt_waiting(self, payload: dict[str, Any]) -> None:
        """Audita o provider que ainda termina depois de timeout/cancelamento."""

        async with self._lock:
            execution_id = UUID(str(payload["node_execution_id"]))
            event = await self.store.append_event(
                self.run.partition_id,
                self.run.pipeline_run_id,
                "node_waiting_external",
                {
                    "node": payload.get("node"),
                    "node_id": payload.get("node_id"),
                    "agent_id": payload.get("agent_id"),
                    "attempt": payload.get("attempt"),
                    "visit": payload.get("visit"),
                    "reason": payload.get("reason"),
                    "occurred_at": _json_datetime(payload.get("occurred_at")),
                },
                self.fence_token,
                node_execution_id=execution_id,
            )
            await self._project_usage(event.event_seq)

    async def on_attempt_started(self, payload: dict[str, Any]) -> None:
        async with self._lock:
            prompt = json.dumps(payload.get("prompt", []), ensure_ascii=False, default=str)
            _enforce_size(prompt, self.settings.inline_payload_max_bytes, "prompt efetivo")
            execution_id = UUID(str(payload["node_execution_id"]))
            node_name = str(payload["node"])
            await self.store.ensure_execution_sequence(
                self.run.partition_id,
                self.run.pipeline_run_id,
                int(payload["execution_seq"]),
                self.fence_token,
            )
            self.current_nodes.add(node_name)
            changed = await self.store.transition_run(
                self.run.partition_id,
                self.run.pipeline_run_id,
                PipelineStatus.RUNNING.value,
                PipelineStatus.RUNNING.value,
                current_nodes=self.current_nodes,
                fence_token=self.fence_token,
            )
            if not changed:
                raise StaleWorkerError("Run deixou de estar running antes do node")
            if execution_id in self.started_events:
                return
            event = await self.store.append_event(
                self.run.partition_id,
                self.run.pipeline_run_id,
                "node_started",
                {
                    "node": node_name,
                    "node_id": payload["node_id"],
                    "agent_id": payload["agent_id"],
                    "provider": payload["provider"],
                    "model": payload["model"],
                    "attempt": payload["attempt"],
                    "visit": payload["visit"],
                    "prompt_hash": _sha256(prompt),
                    "prompt_size_bytes": _byte_size(prompt),
                    "started_at": _json_datetime(payload["started_at"]),
                },
                self.fence_token,
                node_execution_id=execution_id,
            )
            self.started_events.add(execution_id)
            await self._project_usage(event.event_seq)

    async def on_attempt_finished(self, execution: NodeExecution) -> None:
        async with self._lock:
            node = _node_by_name(self.pipeline.definition, execution.node)
            key = (node.node_id, execution.visit_no, execution.attempt)
            attempt = _attempt_record(
                self.run,
                self.catalog,
                execution,
                original_input=self.run.input,
                max_bytes=self.settings.inline_payload_max_bytes,
            ).model_copy(update={"fence_token": self.fence_token})
            if execution.node_execution_id not in self.started_events:
                event = await self.store.append_event(
                    self.run.partition_id,
                    self.run.pipeline_run_id,
                    "node_started",
                    {
                        "node": execution.node,
                        "node_id": node.node_id,
                        "agent_id": node.agent_id,
                        "attempt": execution.attempt,
                        "visit": execution.visit_no,
                        "synthetic": True,
                    },
                    self.fence_token,
                    node_execution_id=execution.node_execution_id,
                )
                self.started_events.add(execution.node_execution_id)
                await self._project_usage(event.event_seq)

            if key not in self.seen_attempts:
                await self.store.save_attempt(attempt, fence_token=self.fence_token)
                self.seen_attempts.add(key)
                self.usage = self.usage.plus(attempt.usage)
                node_attempts_total.labels(
                    provider=attempt.provider,
                    model=attempt.model,
                    status=attempt.status,
                ).inc()
                _observe_tokens(attempt)
                await self._enforce_total_token_budget(attempt.node_execution_id)
            if execution.node_execution_id not in self.finished_events:
                event_type = (
                    "node_completed"
                    if attempt.status == NodeStatus.COMPLETED.value
                    else "node_failed"
                )
                event_data = _bounded_event_data(
                    {
                        "node": attempt.node,
                        "node_id": attempt.node_id,
                        "agent_id": attempt.agent_id,
                        "attempt": attempt.attempt,
                        "visit": attempt.visit,
                        "status": attempt.status,
                        "answer": attempt.answer,
                        "response_hash": attempt.response_hash,
                        "response_size_bytes": attempt.response_size_bytes,
                        "usage": attempt.usage.model_dump(mode="json"),
                        "duration_ms": attempt.duration_ms,
                        "error": attempt.error,
                    },
                    self.settings.inline_payload_max_bytes,
                    omit=("answer",),
                )
                event = await self.store.append_event(
                    self.run.partition_id,
                    self.run.pipeline_run_id,
                    event_type,
                    event_data,
                    self.fence_token,
                    node_execution_id=attempt.node_execution_id,
                )
                self.finished_events.add(execution.node_execution_id)
                await self._project_usage(event.event_seq)

            if execution.node_execution_id not in self.usage_events:
                event = await self.store.append_event(
                    self.run.partition_id,
                    self.run.pipeline_run_id,
                    "usage_updated",
                    {"usage": self.usage.model_dump(mode="json")},
                    self.fence_token,
                    node_execution_id=attempt.node_execution_id,
                )
                self.usage_events.add(execution.node_execution_id)
                await self._project_usage(event.event_seq)

            if _is_final_attempt(attempt, self.catalog, node):
                self._advance_boundary(execution, attempt)
                if self.iteration_limit_exceeded:
                    await self._record_iteration_limit(attempt.node_execution_id)
                await self.store.transition_run(
                    self.run.partition_id,
                    self.run.pipeline_run_id,
                    PipelineStatus.RUNNING.value,
                    PipelineStatus.RUNNING.value,
                    current_nodes=self.current_nodes,
                    fence_token=self.fence_token,
                )
                self.last_checkpoint_execution_id = execution.node_execution_id
                await self.save_checkpoint(next_nodes=self.next_nodes)

    async def on_graph_update(self, update: dict[str, Any]) -> None:
        # A fronteira ja foi persistida pelo hook de cada tentativa, antes do
        # update chegar aqui. Isso cobre inclusive um crash entre dois ramos de
        # fan-out sem voltar a executar o ramo concluido.
        del update

    async def save_checkpoint(
        self,
        *,
        next_nodes: set[str],
        graph_complete: bool = False,
    ) -> None:
        self.checkpoint_seq += 1
        state = {
            "schema_version": 1,
            "terminal": False,
            "graph_complete": graph_complete,
            "messages": [message_to_dict(item) for item in self.messages],
            "pending_superstep_messages": {
                name: message_to_dict(message)
                for name, message in self.pending_superstep_messages.items()
            },
            "responses": [
                _checkpoint_execution(item).model_dump(mode="json")
                for item in self.responses
            ],
            "usage": self.usage.model_dump(mode="json"),
            "node_visits": self.node_visits,
            "failed": self.failed,
            "failure_error": self.failure_error,
            "iteration_limit_exceeded": self.iteration_limit_exceeded,
            "cancelled": self.cancelled,
            "expected_superstep_nodes": sorted(self.expected_superstep_nodes),
            "completed_superstep_nodes": sorted(self.completed_superstep_nodes),
            "pending_next_nodes": sorted(self.pending_next_nodes),
            "join_arrivals": {
                target: sorted(sources)
                for target, sources in self.join_arrivals.items()
                if sources
            },
            "join_fired": sorted(self.join_fired),
            "pipeline_started_at": _json_datetime(
                self.run.started_at or self.run.created_at
            ),
        }
        serialized = json.dumps(state, ensure_ascii=False, default=str)
        persisted_next_nodes = set(next_nodes)
        if _byte_size(serialized) > self.settings.inline_payload_max_bytes:
            self.failed = True
            self.failure_error = (
                "Estado de checkpoint excedeu o limite de "
                f"{self.settings.inline_payload_max_bytes} bytes"
            )
            self.next_nodes = set()
            self.expected_superstep_nodes.clear()
            self.completed_superstep_nodes.clear()
            self.pending_next_nodes.clear()
            persisted_next_nodes = set()
            state.update(
                {
                    "failed": True,
                    "failure_error": self.failure_error,
                    "messages": [],
                    "pending_superstep_messages": {},
                    "responses": [],
                    "payload_omitted": True,
                }
            )
            serialized = json.dumps(state, ensure_ascii=False, default=str)
            _enforce_size(
                serialized,
                self.settings.inline_payload_max_bytes,
                "estado do checkpoint",
            )
            self.messages.clear()
            self.pending_superstep_messages.clear()
            self.responses.clear()
            if not self.payload_event_recorded:
                event = await self.store.append_event(
                    self.run.partition_id,
                    self.run.pipeline_run_id,
                    "pipeline_payload_exceeded",
                    {
                        "limit": self.settings.inline_payload_max_bytes,
                        "error": self.failure_error,
                    },
                    self.fence_token,
                    node_execution_id=self.last_checkpoint_execution_id,
                )
                self.payload_event_recorded = True
                await self._project_usage(event.event_seq)
        await self.store.save_checkpoint(
            self.run.partition_id,
            self.run.pipeline_run_id,
            self.checkpoint_seq,
            state,
            persisted_next_nodes,
            self.fence_token,
        )

    def _recover_persisted_attempts(self, attempts: list[AttemptRecord]) -> bool:
        represented = {item.node_execution_id for item in self.responses}
        recovered = False
        groups: dict[tuple[str, int], list[AttemptRecord]] = {}
        for candidate in attempts:
            groups.setdefault((candidate.node_id, candidate.visit), []).append(candidate)
        final_attempts = [
            max(values, key=lambda item: (item.attempt, item.fence_token))
            for values in groups.values()
        ]
        for attempt in sorted(
            final_attempts,
            key=lambda item: (item.execution_seq, item.attempt, str(item.node_execution_id)),
        ):
            if attempt.node_execution_id in represented:
                continue
            node = next(
                (
                    item
                    for item in self.pipeline.definition.nodes
                    if item.node_id == attempt.node_id or item.name == attempt.node
                ),
                None,
            )
            if node is None:
                self.failed = True
                self.failure_error = (
                    f"Tentativa persistida referencia node desconhecido: {attempt.node_id}"
                )
                self.next_nodes = set()
                recovered = True
                continue
            if attempt.retryable:
                # O provider da tentativa N ja foi consumido. NodeFactory usa
                # este envelope para recompor o prompt corretivo e iniciar em
                # N+1, sem repetir o side effect ja auditado.
                resume_key = f"{node.name}:{attempt.visit}"
                self.resume_attempts[resume_key] = {
                    "last_attempt": attempt.attempt,
                    "raw_response": attempt.raw_response,
                    "schema_errors": list(attempt.validation_errors),
                    "error": _attempt_error_message(attempt),
                    "retry_reason": attempt.retry_reason,
                }
                self.current_nodes.discard(node.name)
                self.completed_superstep_nodes.discard(node.name)
                self.pending_superstep_messages.pop(node.name, None)
                self.expected_superstep_nodes.add(node.name)
                self.next_nodes = set(self.next_nodes or set()) | {node.name}
                recovered = True
                continue
            execution = _execution_from_attempt(attempt, node_name=node.name)
            self._advance_boundary(execution, attempt)
            self.last_checkpoint_execution_id = attempt.node_execution_id
            represented.add(attempt.node_execution_id)
            recovered = True
        return recovered

    def _advance_boundary(
        self,
        execution: NodeExecution,
        attempt: AttemptRecord,
    ) -> None:
        if not any(
            item.node_execution_id == execution.node_execution_id
            for item in self.responses
        ):
            self.responses.append(_checkpoint_execution(execution, attempt))
        node_name = execution.node
        self.node_visits[node_name] = max(
            self.node_visits.get(node_name, 0), execution.visit_no
        )
        self.current_nodes.discard(node_name)
        if attempt.status == NodeStatus.COMPLETED.value and attempt.answer is not None:
            node_spec = _node_by_name(
                self.pipeline.definition, node_name, tolerante=True
            )
            if node_spec is not None and node_spec.writes:
                self.canais[node_spec.writes] = attempt.answer
            # Estado determinístico não fala com modelo: injetar a resposta dele no
            # histórico de mensagens gastaria token de todo agente seguinte para
            # transportar `{"resultado": true}`.
            if node_spec is None or node_spec.node_kind is NodeKind.AGENTE:
                self.pending_superstep_messages[node_name] = AIMessage(
                    content=json.dumps(attempt.answer, ensure_ascii=False)
                )
        elif attempt.status == NodeStatus.CANCELLED.value and not self.failed:
            self.cancelled = True
        else:
            self.failed = True
            if attempt.error and not self.failure_error:
                self.failure_error = str(attempt.error.get("message") or attempt.error)
        self.completed_superstep_nodes.add(node_name)
        self.pending_next_nodes.update(
            _next_nodes(
                self.pipeline.definition,
                {node_name},
                self.responses,
                self.node_visits,
                self.join_arrivals,
                self.join_fired,
                self._routing_state(),
                failed=self.failed or self.cancelled,
            )
        )
        remaining = self.expected_superstep_nodes - self.completed_superstep_nodes
        if self.failed or self.cancelled:
            self.next_nodes = set()
            self.pending_next_nodes.clear()
        elif remaining:
            # Estado parcial usa as mensagens da base do superstep. Outputs de
            # ramos concluidos so sao mesclados quando a barreira fecha.
            self.next_nodes = set(remaining)
        else:
            if (
                self.pending_next_nodes
                and sum(self.node_visits.values())
                >= self.pipeline.definition.limits.max_iterations
            ):
                self.failed = True
                self.iteration_limit_exceeded = True
                self.failure_error = (
                    "Limite de iteracoes excedido: "
                    f"{sum(self.node_visits.values())} >= "
                    f"{self.pipeline.definition.limits.max_iterations}"
                )
                self.next_nodes = set()
                self.pending_next_nodes.clear()
            else:
                self._commit_superstep_messages()
                self.next_nodes = set(self.pending_next_nodes)
                self.expected_superstep_nodes = set(self.next_nodes)
                self.completed_superstep_nodes.clear()
                self.pending_next_nodes.clear()

    def _commit_superstep_messages(self) -> None:
        order = {
            node.name: index
            for index, node in enumerate(self.pipeline.definition.nodes)
        }
        for name in sorted(
            self.pending_superstep_messages,
            key=lambda item: (order.get(item, len(order)), item),
        ):
            self.messages.append(self.pending_superstep_messages[name])
        self.pending_superstep_messages.clear()

    async def _enforce_total_token_budget(self, execution_id: UUID) -> None:
        limit = self.pipeline.definition.limits.max_total_tokens
        if limit is None or self.usage.total_tokens <= limit:
            return
        self.failed = True
        self.cancel_signal.set()
        self.failure_error = (
            f"Limite total de tokens excedido: {self.usage.total_tokens} > {limit}"
        )
        if self.limit_event_recorded:
            return
        event = await self.store.append_event(
            self.run.partition_id,
            self.run.pipeline_run_id,
            "pipeline_limit_exceeded",
            {
                "kind": "max_total_tokens",
                "limit": limit,
                "usage": self.usage.model_dump(mode="json"),
                "error": self.failure_error,
            },
            self.fence_token,
            node_execution_id=execution_id,
        )
        self.limit_event_recorded = True
        await self._project_usage(event.event_seq)

    async def _record_iteration_limit(self, execution_id: UUID | None) -> None:
        if self.iteration_limit_event_recorded:
            return
        event = await self.store.append_event(
            self.run.partition_id,
            self.run.pipeline_run_id,
            "pipeline_limit_exceeded",
            {
                "kind": "max_iterations",
                "limit": self.pipeline.definition.limits.max_iterations,
                "visits": dict(self.node_visits),
                "error": self.failure_error,
            },
            self.fence_token,
            node_execution_id=execution_id,
        )
        self.iteration_limit_event_recorded = True
        await self._project_usage(event.event_seq)

    async def _project_usage(self, event_sequence: int) -> None:
        await self.store.update_totals(
            self.run.partition_id,
            self.run.pipeline_run_id,
            input_tokens=self.usage.input_tokens,
            output_tokens=self.usage.output_tokens,
            total_tokens=self.usage.total_tokens,
            token_source=self.usage.source.value,
            last_event_seq=event_sequence,
            fence_token=self.fence_token,
        )


def _catalog_from_snapshot(run: RunRecord) -> Catalog:
    snapshot = run.snapshot
    try:
        pipeline = PipelineVersion.model_validate(snapshot["pipeline"])
        agents = {
            _definition_key(value, "agent_id"): AgentVersion.model_validate(value)
            for value in _definition_values(snapshot["agents"])
        }
        llms_source = snapshot.get("llms", snapshot.get("llm_configs"))
        llms = {
            _definition_key(value, "llm_config_id"): LLMConfigVersion.model_validate(value)
            for value in _definition_values(llms_source)
        }
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("Snapshot imutavel da run e invalido") from exc
    nodes = {(value.node_id, value.version): value for value in pipeline.nodes}
    return Catalog(
        llms=llms,
        agents=agents,
        nodes=nodes,
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _definition_values(value: Any) -> Iterable[dict[str, Any]]:
    if isinstance(value, dict):
        return value.values()
    if isinstance(value, list):
        return value
    raise TypeError("Colecao de definicoes invalida")


def _definition_key(value: dict[str, Any], field: str) -> tuple[str, int]:
    return str(value[field]), int(value["version"])


def _next_nodes(
    definition: PipelineVersion,
    completed_nodes: set[str],
    responses: list[NodeExecution],
    visits: dict[str, int],
    join_arrivals: dict[str, set[str]],
    join_fired: set[str],
    route_state: dict[str, Any],
    *,
    failed: bool,
) -> set[str]:
    if failed:
        return set()
    selected_edges: list[PipelineEdge] = []
    for source in completed_nodes:
        edges = [edge for edge in definition.edges if edge.source == source]
        if not edges:
            continue
        conditional = [edge for edge in edges if edge.condition is not None]
        if conditional:
            selected = next(
                (
                    edge
                    for edge in conditional
                    if _condition_matches(edge, source, responses, route_state)
                ),
                None,
            )
            if selected:
                selected_edges.append(selected)
            else:
                fallback = next((edge for edge in edges if edge.condition is None), None)
                if fallback:
                    selected_edges.append(fallback)
        else:
            selected_edges.extend(edges)
    targets: set[str] = set()
    for edge in selected_edges:
        # Mesmo redirecionamento por visitas que o roteador do grafo aplica: se os dois
        # lados discordassem, a fronteira durável apontaria para um estado diferente do
        # que o grafo executou.
        destino = redirecionar_por_visitas(definition, edge.target, visits)
        policy = definition.join_policies.get(destino)
        if policy is None:
            targets.add(destino)
            continue
        if policy.value == "any":
            if destino not in join_fired and visits.get(destino, 0) == 0:
                targets.add(destino)
                join_fired.add(destino)
            continue
        arrivals = join_arrivals.setdefault(destino, set())
        arrivals.add(edge.source)
        required = {
            candidate.source for candidate in definition.edges if candidate.target == destino
        }
        if required <= arrivals:
            targets.add(destino)
            arrivals.difference_update(required)
    return targets


def _condition_matches(
    edge: PipelineEdge,
    source: str,
    responses: list[NodeExecution],
    route_state: dict[str, Any],
) -> bool:
    assert edge.condition is not None
    return condicao_satisfeita(
        edge.condition,
        origem=source,
        respostas=responses,
        escopo=escopo_a_partir_do_estado(route_state),
        estado_legado=route_state,
    )


#: Identificador usado na auditoria de estados que não chamam modelo.
_SEM_LLM = "__sem_llm__"


def _attempt_record(
    run: RunRecord,
    catalog: Catalog,
    execution: NodeExecution,
    *,
    original_input: Any,
    max_bytes: int,
) -> AttemptRecord:
    node = _node_by_name(catalog.pipeline(run.pipeline_id, run.pipeline_version), execution.node)
    agent = catalog.agents.get((node.agent_id, node.agent_version))
    llm = catalog.llms.get((node.llm_config_id, node.llm_config_version))
    prompt = json.dumps(original_input, ensure_ascii=False, default=str)
    effective = json.dumps(execution.prompt, ensure_ascii=False, default=str)
    raw = execution.raw_response
    prompt_size = _byte_size(effective)
    answer_json = json.dumps(execution.answer, ensure_ascii=False, default=str)
    response_size = max(_byte_size(raw), _byte_size(answer_json))
    oversized: list[str] = []
    if prompt_size > max_bytes:
        oversized.append(f"prompt efetivo ({prompt_size} bytes)")
    if response_size > max_bytes:
        oversized.append(f"resposta ({response_size} bytes)")
    status = execution.status.value
    answer = execution.answer
    error = {"message": execution.error} if execution.error else None
    retryable = execution.retryable
    retry_reason = execution.retry_reason
    if oversized:
        status = NodeStatus.FAILED.value
        answer = None
        retryable = False
        retry_reason = None
        error = {
            "type": "PayloadTooLargeError",
            "message": ", ".join(oversized) + f" excede o limite de {max_bytes} bytes",
        }
    return AttemptRecord(
        partition_id=run.partition_id,
        pipeline_run_id=run.pipeline_run_id,
        node_execution_id=execution.node_execution_id,
        execution_seq=execution.execution_seq,
        attempt=execution.attempt,
        visit=execution.visit_no,
        iteration=execution.iteration_no,
        node=execution.node,
        node_id=node.node_id,
        node_version=node.version,
        agent=agent.name if agent is not None else node.name,
        agent_id=agent.agent_id if agent is not None else node.node_id,
        agent_version=agent.version if agent is not None else node.version,
        llm_config_id=llm.llm_config_id if llm is not None else _SEM_LLM,
        llm_config_version=llm.version if llm is not None else 1,
        provider=execution.provider,
        model=execution.model,
        status=status,
        prompt=prompt,
        effective_prompt=effective if prompt_size <= max_bytes else None,
        prompt_hash=_sha256(effective),
        prompt_size_bytes=prompt_size,
        user_input_included=execution.user_input_included,
        raw_response=raw if response_size <= max_bytes else None,
        answer=answer,
        response_hash=_sha256(raw),
        response_size_bytes=response_size,
        validation_errors=execution.schema_errors,
        retry_reason=retry_reason,
        retryable=retryable,
        fence_token=0,
        usage=execution.usage,
        queued_at=execution.queued_at,
        started_at=execution.started_at,
        first_token_at=execution.first_token_at,
        finished_at=execution.finished_at,
        duration_ms=execution.duration_ms,
        provider_request_id=execution.provider_request_id,
        provider_model_version=execution.provider_model_version,
        estimated_cost=str(execution.estimated_cost)
        if execution.estimated_cost is not None
        else None,
        currency=execution.currency,
        pricing_version=execution.pricing_version,
        error=error,
    )


def _checkpoint_execution(
    execution: NodeExecution,
    attempt: AttemptRecord | None = None,
) -> NodeExecution:
    """Retem somente o estado necessario para roteamento e retomada."""

    updates: dict[str, Any] = {
        "prompt": [],
        "raw_response": None,
        "schema_errors": [],
    }
    if attempt is not None:
        error = attempt.error.get("message") if attempt.error else None
        updates.update(
            {
                "answer": attempt.answer,
                "status": NodeStatus(attempt.status),
                "error": error[:2048] if error else None,
                "retry_reason": attempt.retry_reason,
                "retryable": attempt.retryable,
            }
        )
    return execution.model_copy(update=updates)


def _execution_from_attempt(
    attempt: AttemptRecord,
    *,
    node_name: str,
) -> NodeExecution:
    started = attempt.started_at or attempt.queued_at or datetime.now(UTC)
    finished = attempt.finished_at or started
    error = attempt.error.get("message") if attempt.error else None
    return NodeExecution(
        node_execution_id=attempt.node_execution_id,
        pipeline_run_id=attempt.pipeline_run_id,
        execution_seq=attempt.execution_seq,
        visit_no=attempt.visit,
        iteration_no=attempt.iteration,
        attempt=attempt.attempt,
        node=node_name,
        node_version=attempt.node_version,
        agent=attempt.agent,
        agent_version=attempt.agent_version,
        provider=attempt.provider,
        model=attempt.model,
        prompt=[],
        user_input_included=attempt.user_input_included,
        raw_response=None,
        answer=attempt.answer,
        schema_errors=attempt.validation_errors,
        usage=attempt.usage,
        queued_at=attempt.queued_at,
        started_at=started,
        first_token_at=attempt.first_token_at,
        finished_at=finished,
        duration_ms=attempt.duration_ms or 0,
        status=NodeStatus(attempt.status),
        provider_request_id=attempt.provider_request_id,
        provider_model_version=attempt.provider_model_version,
        estimated_cost=attempt.estimated_cost,
        currency=attempt.currency,
        pricing_version=attempt.pricing_version,
        error=error,
        retry_reason=attempt.retry_reason,
        retryable=attempt.retryable,
    )


def _attempt_error_message(attempt: AttemptRecord) -> str | None:
    if not attempt.error:
        return None
    value = attempt.error.get("message")
    if value is not None:
        return str(value)
    return json.dumps(attempt.error, ensure_ascii=False, default=str)


def _bounded_event_data(
    data: dict[str, Any],
    maximum: int,
    *,
    omit: tuple[str, ...] = (),
) -> dict[str, Any]:
    serialized = json.dumps(data, ensure_ascii=False, default=str)
    if _byte_size(serialized) <= maximum:
        return data
    bounded = dict(data)
    omitted: list[str] = []
    for key in omit:
        if bounded.get(key) is not None:
            bounded[key] = None
            omitted.append(key)
    if omitted:
        bounded["payload_omitted_fields"] = omitted
    serialized = json.dumps(bounded, ensure_ascii=False, default=str)
    _enforce_size(serialized, maximum, "payload do evento")
    return bounded


def _node_by_name(
    definition: PipelineVersion, name: str, *, tolerante: bool = False
) -> Any:
    encontrado = next((node for node in definition.nodes if node.name == name), None)
    if encontrado is None and not tolerante:
        raise StopIteration(name)
    return encontrado


def _is_final_attempt(attempt: AttemptRecord, catalog: Catalog, node: Any) -> bool:
    del catalog, node
    if attempt.error and attempt.error.get("type") == "PayloadTooLargeError":
        return True
    if attempt.status in {NodeStatus.COMPLETED.value, NodeStatus.CANCELLED.value}:
        return True
    return not attempt.retryable


async def _all_events(store: RunStore, run: RunRecord) -> list[EventRecord]:
    values: list[EventRecord] = []
    sequence = 0
    while True:
        page = await store.list_events_after(
            run.partition_id, run.pipeline_run_id, sequence, limit=500
        )
        if not page:
            return values
        values.extend(page)
        sequence = max(event.event_seq for event in page)
        if len(page) < 500:
            return values


async def _ensure_terminal_event(
    store: RunStore,
    run: RunRecord,
    fence_token: int,
    event_type: str,
    data: dict[str, Any],
) -> EventRecord:
    existing = await _all_events(store, run)
    found = next((event for event in reversed(existing) if event.type == event_type), None)
    if found:
        return found
    return await store.append_event(
        run.partition_id,
        run.pipeline_run_id,
        event_type,
        data,
        fence_token,
    )


def _sum_attempt_usage(attempts: list[AttemptRecord]) -> TokenUsage:
    result = TokenUsage()
    for attempt in attempts:
        result = result.plus(attempt.usage)
    return result


def _duration_ms(run: RunRecord, finished_at: datetime) -> int:
    return max(
        0,
        int((finished_at - (run.started_at or run.created_at)).total_seconds() * 1000),
    )


def _observe_tokens(attempt: AttemptRecord) -> None:
    source = attempt.usage.source.value
    llm_tokens_total.labels(
        provider=attempt.provider,
        model=attempt.model,
        direction="input",
        source=source,
    ).inc(attempt.usage.input_tokens)
    llm_tokens_total.labels(
        provider=attempt.provider,
        model=attempt.model,
        direction="output",
        source=source,
    ).inc(attempt.usage.output_tokens)


def _enforce_size(value: str, maximum: int, label: str) -> None:
    size = _byte_size(value)
    if size > maximum:
        raise PayloadTooLargeError(f"{label} excede {maximum} bytes ({size})")


def _sha256(value: str | None) -> str | None:
    return hashlib.sha256(value.encode("utf-8")).hexdigest() if value is not None else None


def _byte_size(value: str | None) -> int:
    return len(value.encode("utf-8")) if value is not None else 0


def _json_datetime(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


def _is_transient_execution_error(error: Exception) -> bool:
    if isinstance(error, (ConnectionError, TimeoutError, OSError)):
        return True
    return type(error).__module__.split(".", 1)[0] in {
        "aio_pika",
        "aiormq",
        "cassandra",
    }


_EVENT_TO_STATUS = {
    "pipeline_completed": PipelineStatus.COMPLETED,
    "pipeline_failed": PipelineStatus.FAILED,
    "pipeline_cancelled": PipelineStatus.CANCELLED,
}
_STATUS_TO_EVENT = {status: event for event, status in _EVENT_TO_STATUS.items()}
