"""Estados que não chamam modelo: ``verificacao`` e ``final``.

Ambos devolvem o mesmo dataclass ``Node`` que o estado de agente, para que
``PipelineFactory`` continue vendo um único tipo e nenhum ``if`` novo apareça na
montagem do grafo. A diferença está apenas na ação.

Os dois gravam linha de auditoria (``NodeExecution``) com ``provider="interno"`` e uso
zero de tokens. Isso é deliberado: uma verificação aparece na linha do tempo como
qualquer outro estado, com duração real e resposta inspecionável, sem inventar um
provedor que não foi chamado.
"""

from __future__ import annotations

import asyncio
from typing import Any, Literal

from app.domain import NodeKind, NodeStatus, NodeVersion, TokenUsage, utc_now
from app.expressions import Expressao
from app.node.node_factory import (
    EstadoDeExecucao,
    Node,
    NodeState,
    _cancel_is_set,
    _execution_id,
    _execution_sequence,
    _limit_error,
    _notify_finished,
    _notify_started,
    _record,
    _state_update,
)
from app.routing import escopo_a_partir_do_estado

QuandoAusente = Literal["falha", "falso"]


def criar_verificacao(
    *,
    name: str,
    node_id: str | None = None,
    version: int = 1,
    partition_id: str = "default",
    expressao: str,
    escreve: str,
    quando_ausente: QuandoAusente = "falha",
    max_visits: int | None = None,
    on_visits_exceeded: str | None = None,
) -> Node:
    """Estado determinístico que avalia uma expressão sobre o estado.

    ``quando_ausente`` tem default ``"falha"`` de propósito. Se
    ``produto.itens.length >= 3`` resolvesse falso apenas porque ``produto`` não existe,
    a pipeline tomaria o ramo de recusa pela razão errada e a auditoria diria
    "verificação reprovou" em lugar de "o estado não tinha o campo".
    """
    compilada = Expressao.compilar(expressao)
    definition = NodeVersion(
        partition_id=partition_id,
        node_id=node_id or name,
        version=version,
        name=name,
        node_kind=NodeKind.VERIFICACAO,
        expression=compilada.fonte,
        writes=escreve,
        max_visits=max_visits,
        on_visits_exceeded=on_visits_exceeded,
    )

    async def executar(state: EstadoDeExecucao) -> dict[str, Any]:
        return await _executar_verificacao(definition, compilada, escreve, quando_ausente, state)

    return Node(
        definition.name,
        definition,
        None,
        None,
        lambda state: asyncio.run(executar(state)),
        executar,
    )


def criar_final(
    *,
    name: str,
    node_id: str | None = None,
    version: int = 1,
    partition_id: str = "default",
    desfecho: str,
    mensagem: str | None = None,
) -> Node:
    """Estado terminal nomeado.

    Grava o desfecho no canal reservado ``desfecho`` e não tem transição de saída, de
    modo que a fronteira durável fica vazia e a execução conclui. É assim que "recusado"
    produz uma run ``completed`` em vez de ``failed``.
    """
    definition = NodeVersion(
        partition_id=partition_id,
        node_id=node_id or name,
        version=version,
        name=name,
        node_kind=NodeKind.FINAL,
        outcome=desfecho,
        outcome_message=mensagem,
        writes="desfecho",
    )

    async def executar(state: EstadoDeExecucao) -> dict[str, Any]:
        return await _executar_final(definition, state)

    return Node(
        definition.name,
        definition,
        None,
        None,
        lambda state: asyncio.run(executar(state)),
        executar,
    )


async def _preambulo(
    definition: NodeVersion, state: NodeState
) -> tuple[int, int, dict[str, Any] | None]:
    """Visita, sequência e — quando houver — o update de aborto já pronto."""
    visit_no = state.get("node_visits", {}).get(definition.name, 0) + 1
    execution_seq = _execution_sequence(state, definition.name, visit_no)
    limite = _limit_error(state)
    cancelado = state.get("cancel_requested", False) or _cancel_is_set(state)
    if limite is None and not cancelado:
        return visit_no, execution_seq, None
    agora = utc_now()
    registro = _record(
        node=definition,
        agent=None,
        config=None,
        state=state,
        execution_seq=execution_seq,
        visit_no=visit_no,
        attempt=1,
        prompt=[],
        started_at=agora,
        finished_at=agora,
        status=NodeStatus.FAILED if limite else NodeStatus.CANCELLED,
        error=limite or "Cancelamento solicitado antes do estado determinístico",
    )
    await _notify_finished(state, registro)
    return (
        visit_no,
        execution_seq,
        _state_update(
            definition.name, [registro], [], failed=bool(limite), visit_no=visit_no
        ),
    )


async def _anunciar_inicio(
    definition: NodeVersion, state: NodeState, *, execution_seq: int, visit_no: int
) -> None:
    await _notify_started(
        state,
        {
            "node_execution_id": _execution_id(
                state.get("pipeline_run_id"), definition, visit_no, 1
            ),
            "pipeline_run_id": state.get("pipeline_run_id"),
            "execution_seq": execution_seq,
            "attempt": 1,
            "visit": visit_no,
            "node": definition.name,
            "node_id": definition.node_id,
            "node_version": definition.version,
            "agent": definition.name,
            "agent_id": definition.node_id,
            "agent_version": definition.version,
            "llm_config_id": "__sem_llm__",
            "llm_config_version": 1,
            "provider": "interno",
            "model": definition.node_kind.value,
            "prompt": [],
            "user_input_included": False,
            "started_at": utc_now(),
        },
    )


async def _executar_verificacao(
    definition: NodeVersion,
    compilada: Expressao,
    escreve: str,
    quando_ausente: QuandoAusente,
    state: NodeState,
) -> dict[str, Any]:
    visit_no, execution_seq, abortado = await _preambulo(definition, state)
    if abortado is not None:
        return abortado
    iniciado_em = utc_now()
    await _anunciar_inicio(
        definition, state, execution_seq=execution_seq, visit_no=visit_no
    )
    resultado = compilada.avaliar_detalhado(escopo_a_partir_do_estado(state))
    indefinido = bool(resultado.caminhos_ausentes)
    falhou = indefinido and quando_ausente == "falha"
    resposta: dict[str, Any] | None = None
    erro: str | None = None
    if falhou:
        erro = "Expressão referencia campo ausente: " + ", ".join(resultado.caminhos_ausentes)
    else:
        resposta = {
            "resultado": resultado.verdadeiro,
            "expressao": compilada.fonte,
            "indefinido": indefinido,
            "caminhos_ausentes": list(resultado.caminhos_ausentes),
        }
    terminado_em = utc_now()
    registro = _record(
        node=definition,
        agent=None,
        config=None,
        state=state,
        execution_seq=execution_seq,
        visit_no=visit_no,
        attempt=1,
        prompt=[],
        started_at=iniciado_em,
        finished_at=terminado_em,
        status=NodeStatus.FAILED if falhou else NodeStatus.COMPLETED,
        usage=TokenUsage(),
        answer=resposta,
        error=erro,
    )
    await _notify_finished(state, registro)
    return _state_update(
        definition.name,
        [registro],
        [],
        failed=falhou,
        visit_no=visit_no,
        canal_escrito=None if falhou else escreve,
        valor_do_canal=resposta,
    )


async def _executar_final(definition: NodeVersion, state: NodeState) -> dict[str, Any]:
    visit_no, execution_seq, abortado = await _preambulo(definition, state)
    if abortado is not None:
        return abortado
    iniciado_em = utc_now()
    await _anunciar_inicio(
        definition, state, execution_seq=execution_seq, visit_no=visit_no
    )
    resposta = {
        "desfecho": definition.outcome,
        "mensagem": definition.outcome_message,
    }
    registro = _record(
        node=definition,
        agent=None,
        config=None,
        state=state,
        execution_seq=execution_seq,
        visit_no=visit_no,
        attempt=1,
        prompt=[],
        started_at=iniciado_em,
        finished_at=utc_now(),
        status=NodeStatus.COMPLETED,
        usage=TokenUsage(),
        answer=resposta,
    )
    await _notify_finished(state, registro)
    return _state_update(
        definition.name,
        [registro],
        [],
        failed=False,
        visit_no=visit_no,
        canal_escrito="desfecho",
        valor_do_canal=resposta,
    )
