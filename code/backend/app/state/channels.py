"""Reducers nomeados e nomes reservados dos canais de estado.

Um reducer é a função que o LangGraph aplica quando duas escritas chegam ao mesmo canal
no mesmo superstep, e é também o que decide o comportamento do canal ao longo de um
ciclo. Manter o conjunto fechado e nomeado é o que permite declará-lo em YAML e
gravá-lo no snapshot imutável.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from typing import Any, Final

from app.domain import ChannelReducer, ChannelType, StateChannel


def _substitui(esquerda: Any, direita: Any) -> Any:
    return direita


def _acumula(esquerda: Any, direita: Any) -> list[Any]:
    return [*_como_lista(esquerda), *_como_lista(direita)]


def _mescla(esquerda: Any, direita: Any) -> dict[str, Any]:
    base = dict(esquerda) if isinstance(esquerda, dict) else {}
    novo = dict(direita) if isinstance(direita, dict) else {}
    return {**base, **novo}


def _soma(esquerda: Any, direita: Any) -> Any:
    return (esquerda or 0) + (direita or 0)


def _maximo(esquerda: Any, direita: Any) -> Any:
    return max(esquerda or 0, direita or 0)


def _como_lista(valor: Any) -> list[Any]:
    if valor is None:
        return []
    if isinstance(valor, list):
        return valor
    if isinstance(valor, tuple):
        return list(valor)
    return [valor]


REDUCERS: Final[dict[ChannelReducer, Callable[[Any, Any], Any]]] = {
    ChannelReducer.SUBSTITUI: _substitui,
    ChannelReducer.ACUMULA: _acumula,
    ChannelReducer.MESCLA: _mescla,
    ChannelReducer.SOMA: _soma,
    ChannelReducer.MAXIMO: _maximo,
}

VALOR_INICIAL: Final[dict[ChannelReducer, Callable[[], Any]]] = {
    ChannelReducer.SUBSTITUI: lambda: None,
    ChannelReducer.ACUMULA: list,
    ChannelReducer.MESCLA: dict,
    ChannelReducer.SOMA: lambda: 0,
    ChannelReducer.MAXIMO: lambda: 0,
}

TIPO_PYTHON: Final[dict[ChannelType, Any]] = {
    ChannelType.TEXTO: str,
    ChannelType.NUMERO: float,
    ChannelType.INTEIRO: int,
    ChannelType.BOOLEANO: bool,
    ChannelType.OBJETO: dict,
    ChannelType.LISTA: list,
}

#: Nomes que a plataforma já usa no estado do grafo, mais as raízes que uma expressão
#: de transição reserva para si. Um canal declarado com um destes nomes silenciosamente
#: sobrescreveria mecanismo interno, então a colisão é erro de autoria.
CANAIS_RESERVADOS: Final[frozenset[str]] = frozenset(
    {
        "messages",
        "previous_messages",
        "user_input",
        "prompt",
        "pipeline_run_id",
        "responses",
        "usage",
        "node_visits",
        "cancel_requested",
        "failed",
        "route",
        "rotas_bloqueadas",
        "context",
        "pipeline_started_at",
        "max_duration_seconds",
        "max_total_tokens",
        "resume_next_nodes",
        "entrada",
        "resposta",
        "visitas",
        "uso",
        "contexto",
        "desfecho",
    }
)


def validar_canais(canais: Sequence[StateChannel]) -> None:
    """Recusa nome reservado e nome duplicado na carga do catálogo."""
    vistos: set[str] = set()
    for canal in canais:
        if canal.name in CANAIS_RESERVADOS:
            raise ValueError(
                f"Canal {canal.name!r} usa um nome reservado pela plataforma. "
                f"Reservados: {', '.join(sorted(CANAIS_RESERVADOS))}"
            )
        if canal.name in vistos:
            raise ValueError(f"Canal {canal.name!r} declarado mais de uma vez")
        vistos.add(canal.name)


def valores_iniciais(canais: Iterable[StateChannel]) -> dict[str, Any]:
    """Semente de cada canal.

    Sem isto, ler um canal nunca escrito levantaria ``KeyError`` no meio do superstep
    em vez de resolver para ausente, que é a semântica desejada.
    """
    return {canal.name: VALOR_INICIAL[canal.reducer]() for canal in canais}


def reducer_de(canal: StateChannel) -> Callable[[Any, Any], Any]:
    return REDUCERS[canal.reducer]
