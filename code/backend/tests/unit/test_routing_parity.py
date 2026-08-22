"""O grafo compilado e o worker precisam decidir a mesma coisa.

Existiam duas implementações independentes da resolução de condição, alimentadas por
dicionários de estado diferentes. Divergência entre elas não aparece como erro de
roteamento: aparece como ``"Grafo terminou sem avancar a fronteira duravel"``, que não
aponta a causa. Este arquivo trava a paridade.
"""

from datetime import UTC, datetime

import pytest

from app.domain import NodeExecution, NodeStatus, PipelineEdge, RouteCondition, TokenUsage
from app.pipeline.pipeline_factory import _matches as decidir_no_grafo
from app.worker.executor import _condition_matches as decidir_no_worker

AGORA = datetime(2026, 8, 21, 12, 0, tzinfo=UTC)


def execucao(node: str, answer: object) -> NodeExecution:
    return NodeExecution(
        node=node,
        agent="agente",
        provider="fake",
        model="fake-1",
        user_input_included=False,
        answer=answer,
        usage=TokenUsage(input_tokens=1, output_tokens=1),
        started_at=AGORA,
        finished_at=AGORA,
        duration_ms=1,
        status=NodeStatus.COMPLETED,
    )


RESPOSTAS = [
    execucao("avalia", {"aprovado": False, "motivo": "faltou publico", "nota": 4}),
    execucao("monta", {"itens": ["a", "b", "c"]}),
    execucao("avalia", {"aprovado": True, "motivo": "ok", "nota": 9}),
]

ESTADO = {
    "user_input": "briefing longo",
    "responses": RESPOSTAS,
    "usage": TokenUsage(input_tokens=100, output_tokens=200),
    "node_visits": {"monta": 2, "avalia": 2},
    "failed": False,
    "cancel_requested": False,
    "context": {"flag": True, "loop": False, "_interno": "invisivel"},
    "parecer": {"aprovado": True, "nota": 9},
}

CASOS = [
    # forma legada: answer.<campo> resolve a ÚLTIMA resposta do node de origem
    (RouteCondition(field="answer.aprovado", equals=True), "avalia"),
    (RouteCondition(field="answer.aprovado", equals=False), "avalia"),
    (RouteCondition(field="answer.motivo", equals="ok"), "avalia"),
    (RouteCondition(field="answer.nota", equals=9), "avalia"),
    (RouteCondition(field="answer.itens", equals=["a", "b", "c"]), "monta"),
    (RouteCondition(field="answer.aprovado", equals=True), "monta"),
    (RouteCondition(field="answer.inexistente", equals=None), "avalia"),
    # forma legada: caminho no estado
    (RouteCondition(field="context.flag", equals=True), "avalia"),
    (RouteCondition(field="context.loop", equals=True), "avalia"),
    (RouteCondition(field="context.ausente", equals=None), "avalia"),
    (RouteCondition(field="node_visits.monta", equals=2), "avalia"),
    (RouteCondition(field="failed", equals=False), "avalia"),
    # forma nova: expressão
    (RouteCondition(expression="resposta.avalia.aprovado == true"), "avalia"),
    (RouteCondition(expression="resposta.avalia.aprovado == false"), "avalia"),
    (RouteCondition(expression="resposta.monta.itens.length >= 3"), "avalia"),
    (RouteCondition(expression="visitas.monta >= 3"), "avalia"),
    (RouteCondition(expression="visitas.monta >= 2 and resposta.avalia.nota > 5"), "avalia"),
    (RouteCondition(expression="uso.total_tokens > 250"), "avalia"),
    (RouteCondition(expression="contexto.flag == true"), "avalia"),
    (RouteCondition(expression="contexto.ausente == true"), "avalia"),
    (RouteCondition(expression="parecer.nota >= 9"), "avalia"),
    # a expressão alcança a resposta de OUTRO node, o que a forma legada não permite
    (RouteCondition(expression="resposta.monta.itens[0] == 'a'"), "avalia"),
]


@pytest.mark.parametrize(("condicao", "origem"), CASOS)
def test_grafo_e_worker_decidem_igual(condicao: RouteCondition, origem: str) -> None:
    aresta = PipelineEdge(source=origem, target="destino", condition=condicao)
    no_grafo = decidir_no_grafo(ESTADO, condicao, origem)
    no_worker = decidir_no_worker(aresta, origem, RESPOSTAS, ESTADO)
    assert no_grafo is no_worker, (
        f"divergência em {condicao!r} a partir de {origem!r}: "
        f"grafo={no_grafo} worker={no_worker}"
    )


def test_respostas_serializadas_como_dicionario_tambem_batem() -> None:
    """O worker reconstrói ``responses`` do checkpoint, onde são dicionários."""
    como_dicts = [item.model_dump(mode="json") for item in RESPOSTAS]
    estado = {**ESTADO, "responses": como_dicts}
    condicao = RouteCondition(field="answer.aprovado", equals=True)
    aresta = PipelineEdge(source="avalia", target="destino", condition=condicao)
    assert decidir_no_grafo(estado, condicao, "avalia") is True
    assert decidir_no_worker(aresta, "avalia", como_dicts, estado) is True


def test_expressao_nao_alcanca_chaves_internas_do_contexto() -> None:
    condicao = RouteCondition(expression="contexto.interno == 'invisivel'")
    assert decidir_no_grafo(ESTADO, condicao, "avalia") is False


def test_condicao_exige_exatamente_uma_forma() -> None:
    with pytest.raises(ValueError, match="expression ou field"):
        RouteCondition()
    with pytest.raises(ValueError, match="não os dois"):
        RouteCondition(field="answer.x", equals=1, expression="entrada == 1")


def test_canal_ausente_no_escopo_do_worker_muda_a_decisao() -> None:
    """Regressão do bug que fazia a máquina girar em círculo.

    O escopo do worker era montado só com `run.input` + messages/responses/usage/visits.
    Um canal escrito por um estado — `decisao`, `produto`, `parecer` — não aparecia ali,
    então `decisao.resultado == true` era FALSO no worker e VERDADEIRO no grafo. O grafo
    ia para o desfecho certo, o worker gravava outra fronteira, reinvocava o grafo, e a
    pipeline repetia o ciclo até esgotar o limite de visitas.
    """
    condicao = RouteCondition(expression="decisao.resultado == true")
    aresta = PipelineEdge(source="decide", target="aprovado", condition=condicao)

    com_canal = {**ESTADO, "decisao": {"resultado": True}}
    sem_canal = {key: value for key, value in ESTADO.items() if key != "decisao"}

    assert decidir_no_grafo(com_canal, condicao, "decide") is True
    assert decidir_no_worker(aresta, "decide", RESPOSTAS, com_canal) is True
    # sem o canal os dois concordam em falso — o que importa é concordarem
    assert decidir_no_grafo(sem_canal, condicao, "decide") is False
    assert decidir_no_worker(aresta, "decide", RESPOSTAS, sem_canal) is False
