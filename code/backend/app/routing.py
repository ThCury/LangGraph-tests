"""Decisão de roteamento compartilhada pelo grafo compilado e pelo worker.

Existiam duas implementações independentes deste cálculo: ``_condition_router``/
``_matches`` em ``pipeline_factory`` decidia dentro do grafo do LangGraph, e
``_next_nodes``/``_condition_matches`` em ``worker.executor`` decidia a fronteira
durável gravada no checkpoint. As duas precisavam concordar sempre; quando não
concordavam, o sintoma era a mensagem ``"Grafo terminou sem avancar a fronteira
duravel"``, que não diz nada sobre a causa.

Este módulo é a única fonte da decisão. Os dois chamadores passam o estado que têm e
recebem a mesma resposta, por construção — é o que ``tests/unit/test_routing_parity.py``
verifica.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from app.domain import NodeVersion, PipelineVersion, RouteCondition
from app.expressions import Expressao

PREFIXO_RESPOSTA_LEGADO = "answer."

RAIZES_PADRAO: frozenset[str] = frozenset(
    {"entrada", "resposta", "visitas", "uso", "contexto"}
)

CANAIS_DE_PLATAFORMA: frozenset[str] = frozenset(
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
    }
)


def escopo_de_roteamento(
    *,
    entrada: Any = None,
    canais: Mapping[str, Any] | None = None,
    respostas: Sequence[Any] = (),
    visitas: Mapping[str, int] | None = None,
    uso: Any = None,
    contexto: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Escopo canônico de uma expressão de transição.

    ``resposta`` mapeia nome do node para a última resposta válida daquele node, o que
    remove uma limitação real da forma legada: ``answer.`` só alcança a resposta do
    próprio node de origem da aresta, tornando impossível rotear pela saída de um
    estado anterior.
    """
    escopo: dict[str, Any] = dict(canais or {})
    escopo["entrada"] = entrada if entrada is not None else {}
    escopo["resposta"] = _respostas_por_node(respostas)
    escopo["visitas"] = dict(visitas or {})
    escopo["uso"] = _como_dicionario(uso)
    escopo["contexto"] = {
        chave: valor
        for chave, valor in (contexto or {}).items()
        if isinstance(chave, str) and not chave.startswith("_")
    }
    return escopo


def escopo_a_partir_do_estado(estado: Mapping[str, Any]) -> dict[str, Any]:
    """Monta o escopo canônico a partir de um dicionário de estado.

    Os dois chamadores passam por aqui — o grafo com o ``NodeState`` e o worker com o
    estado que reconstrói do checkpoint. Ter uma única extração é o que garante que os
    dois vejam as mesmas raízes com os mesmos valores.
    """
    return escopo_de_roteamento(
        entrada=_entrada_de(estado),
        canais={
            chave: valor
            for chave, valor in estado.items()
            if isinstance(chave, str) and chave not in CANAIS_DE_PLATAFORMA
        },
        respostas=estado.get("responses", ()) or (),
        visitas=estado.get("node_visits", {}) or {},
        uso=estado.get("usage"),
        contexto=estado.get("context", {}) or {},
    )


def _entrada_de(estado: Mapping[str, Any]) -> Any:
    entrada = estado.get("user_input")
    if entrada is None:
        entrada = estado.get("prompt")
    return entrada if entrada is not None else {}


def condicao_satisfeita(
    condicao: RouteCondition,
    *,
    origem: str,
    respostas: Sequence[Any],
    escopo: Mapping[str, Any],
    estado_legado: Mapping[str, Any],
) -> bool:
    """Avalia a condição de uma aresta.

    ``escopo`` alimenta a forma ``expression``. ``estado_legado`` alimenta a forma
    ``field``/``equals``, preservando byte a byte a semântica que já está gravada em
    snapshots imutáveis: caminho resolvido contra o dicionário de estado que o
    chamador possui, sem levantar quando um segmento não existe.
    """
    if condicao.expression is not None:
        return Expressao.compilar(condicao.expression).avaliar(escopo)
    return _igualdade_legada(condicao, origem=origem, respostas=respostas, estado=estado_legado)


def _igualdade_legada(
    condicao: RouteCondition,
    *,
    origem: str,
    respostas: Sequence[Any],
    estado: Mapping[str, Any],
) -> bool:
    campo = condicao.field or ""
    if campo.startswith(PREFIXO_RESPOSTA_LEGADO):
        valor: Any = _ultima_resposta(respostas, origem)
        partes = campo.split(".")[1:]
    else:
        valor = estado
        partes = campo.split(".")
    for parte in partes:
        if isinstance(valor, Mapping):
            valor = valor.get(parte)
        else:
            valor = getattr(valor, parte, None)
    return bool(valor == condicao.equals)


def _ultima_resposta(respostas: Sequence[Any], node: str) -> Any:
    encontrada: Any = None
    for item in respostas:
        atual_node = item.get("node") if isinstance(item, Mapping) else getattr(item, "node", None)
        resposta = (
            item.get("answer") if isinstance(item, Mapping) else getattr(item, "answer", None)
        )
        if atual_node == node and resposta is not None:
            encontrada = resposta
    return encontrada


def _respostas_por_node(respostas: Sequence[Any]) -> dict[str, Any]:
    por_node: dict[str, Any] = {}
    for item in respostas:
        node = item.get("node") if isinstance(item, Mapping) else getattr(item, "node", None)
        resposta = (
            item.get("answer") if isinstance(item, Mapping) else getattr(item, "answer", None)
        )
        if isinstance(node, str) and resposta is not None:
            por_node[node] = resposta
    return por_node


def _como_dicionario(valor: Any) -> dict[str, Any]:
    if valor is None:
        return {}
    if isinstance(valor, Mapping):
        return dict(valor)
    despejo = getattr(valor, "model_dump", None)
    if callable(despejo):
        resultado = despejo(mode="json")
        return resultado if isinstance(resultado, dict) else {}
    return {}


def estado_por_nome(definition: PipelineVersion, nome: str) -> NodeVersion | None:
    for node in definition.nodes:
        if node.name == nome:
            return node
    return None


def redirecionar_por_visitas(
    definition: PipelineVersion, destino: str, visitas: Mapping[str, int]
) -> str:
    """Troca o destino pelo estado de escape quando o ciclo esgotou suas visitas.

    O limite é por estado, não a soma de visitas de toda a pipeline — que é o que
    ``PipelineLimits.max_iterations`` mede e que continua existindo como disjuntor de
    última instância. E esgotar o limite leva a um estado nomeado, de modo que "não
    convergiu em 3 tentativas" termina a execução como concluída com desfecho de recusa,
    em vez de falha.

    Ambos os lados do roteamento chamam esta função, então não podem discordar.
    """
    estado = estado_por_nome(definition, destino)
    if estado is None or estado.max_visits is None:
        return destino
    if visitas.get(destino, 0) < estado.max_visits:
        return destino
    # O modelo garante que on_visits_exceeded existe quando max_visits existe.
    return estado.on_visits_exceeded or destino


def raizes_validas(canais: Sequence[str] = ()) -> frozenset[str]:
    """Raízes aceitas numa expressão: as padrão mais os canais declarados."""
    return RAIZES_PADRAO | frozenset(canais)


def validar_condicao(condicao: RouteCondition, *, canais: Sequence[str] = ()) -> None:
    """Compila a expressão na carga do catálogo, para que erro não chegue ao worker."""
    if condicao.expression is None:
        return
    Expressao.compilar(condicao.expression, raizes=raizes_validas(canais))


__all__ = [
    "CANAIS_DE_PLATAFORMA",
    "RAIZES_PADRAO",
    "estado_por_nome",
    "redirecionar_por_visitas",
    "condicao_satisfeita",
    "escopo_a_partir_do_estado",
    "escopo_de_roteamento",
    "raizes_validas",
    "validar_condicao",
]
