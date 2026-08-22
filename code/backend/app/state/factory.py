"""Construção do estado do LangGraph a partir dos canais declarados.

``NodeState`` é um ``TypedDict`` fixo: os canais são os que a plataforma escreveu em
código, e nada mais. Isso impede que uma pipeline declare ``produto`` ou ``criticas``,
e é o que força o feedback de um ciclo a viajar pelo histórico de mensagens — de onde
vem o crescimento sem limite do prompt a cada volta.

``StateFactory`` monta um ``TypedDict`` em tempo de execução com os canais de plataforma
mais os declarados, cada um anotado com o seu reducer nomeado.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Annotated, Any, TypedDict

from app.domain import StateChannel
from app.node import NodeState
from app.state.channels import TIPO_PYTHON, reducer_de, validar_canais

_CACHE: dict[tuple[tuple[str, str, str], ...], type] = {}


class StateFactory:
    @staticmethod
    def construir(canais: Sequence[StateChannel]) -> type:
        """Devolve o tipo de estado para uma pipeline.

        Sem canais declarados devolve ``NodeState`` inalterado, o que mantém o
        comportamento e as assinaturas existentes intactos.
        """
        if not canais:
            return NodeState
        validar_canais(canais)
        chave = tuple(
            sorted((canal.name, canal.type.value, canal.reducer.value) for canal in canais)
        )
        emcache = _CACHE.get(chave)
        if emcache is not None:
            return emcache
        anotacoes: dict[str, Any] = dict(NodeState.__annotations__)
        for canal in canais:
            anotacoes[canal.name] = Annotated[TIPO_PYTHON[canal.type], reducer_de(canal)]
        tipo = TypedDict("EstadoDaPipeline", anotacoes, total=False)  # type: ignore[operator]
        _CACHE[chave] = tipo
        return tipo


def limpar_cache() -> None:
    """Usado apenas em teste."""
    _CACHE.clear()
