"""Estados que não chamam modelo: verificação e final."""

import pytest

from app.agents import AgentFactory
from app.domain import LLMConfigVersion, PipelineEdge, RouteCondition, StateChannel
from app.node import NodeFactory, criar_final, criar_verificacao
from app.orchestrator import LLMFactory
from app.pipeline import PipelineFactory

SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "properties": {"texto": {"type": "string"}},
    "required": ["texto"],
}


def agente(nome: str, respostas: list[str], **extra):
    config = LLMConfigVersion(
        llm_config_id=f"fake_{nome}",
        name="Fake",
        provider="fake",
        model="fake-1",
        parameters={"responses": respostas, "input_tokens": 5, "output_tokens": 5},
    )
    return NodeFactory.create(
        name=nome,
        agent=AgentFactory.create(
            name=nome, system_prompt="Responda JSON.", response_schema=SCHEMA
        ),
        llm=LLMFactory.create(config),
        llm_config=config,
        **extra,
    )


def montar(resposta: str):
    """Grafo: monta -> decide -> aprovado | recusado."""
    return PipelineFactory.create_graph(
        nodes=[
            agente("monta", [resposta], writes="produto"),
            criar_verificacao(
                name="decide", expressao="produto.texto == 'ok'", escreve="decisao"
            ),
            criar_final(name="aprovado", desfecho="aprovado", mensagem="Produto aceito."),
            criar_final(name="recusado", desfecho="recusado"),
        ],
        edges=[
            PipelineEdge(source="monta", target="decide"),
            PipelineEdge(
                source="decide",
                target="aprovado",
                condition=RouteCondition(expression="decisao.resultado == true"),
            ),
            PipelineEdge(source="decide", target="recusado"),
        ],
        entry_nodes=["monta"],
        finish_nodes=["aprovado", "recusado"],
        pipeline_id="decisao",
        state_channels=[
            StateChannel(name="produto"),
            StateChannel(name="decisao"),
        ],
    )


def test_verificacao_roteia_para_o_desfecho_aprovado() -> None:
    resultado = montar('{"texto":"ok"}').invoke("vai")

    percorridos = [attempt.node for attempt in resultado["responses"]]
    assert percorridos == ["monta", "decide", "aprovado"]
    assert resultado["decisao"]["resultado"] is True
    assert resultado["desfecho"] == {"desfecho": "aprovado", "mensagem": "Produto aceito."}
    assert resultado["failed"] is False


def test_verificacao_roteia_para_o_desfecho_recusado() -> None:
    resultado = montar('{"texto":"ruim"}').invoke("vai")

    assert [attempt.node for attempt in resultado["responses"]] == [
        "monta",
        "decide",
        "recusado",
    ]
    assert resultado["decisao"]["resultado"] is False
    assert resultado["desfecho"]["desfecho"] == "recusado"
    # Um desfecho de recusa é uma conclusão, não uma falha da execução.
    assert resultado["failed"] is False


def test_verificacao_e_final_nao_gastam_token() -> None:
    resultado = montar('{"texto":"ok"}').invoke("vai")

    por_node = {attempt.node: attempt for attempt in resultado["responses"]}
    assert por_node["decide"].usage.total_tokens == 0
    assert por_node["aprovado"].usage.total_tokens == 0
    assert por_node["decide"].provider == "interno"
    assert por_node["decide"].model == "verificacao"
    assert por_node["aprovado"].model == "final"
    # todo o consumo veio do único estado de agente
    assert resultado["usage"].total_tokens == por_node["monta"].usage.total_tokens == 10


def test_verificacao_aparece_na_auditoria_com_a_expressao() -> None:
    resultado = montar('{"texto":"ok"}').invoke("vai")
    decide = next(item for item in resultado["responses"] if item.node == "decide")

    assert decide.answer["expressao"] == "produto.texto == 'ok'"
    assert decide.answer["indefinido"] is False
    assert decide.prompt == []
    assert decide.raw_response is None
    assert decide.duration_ms >= 0


def test_campo_ausente_falha_por_padrao_citando_o_caminho() -> None:
    pipeline = PipelineFactory.create_graph(
        nodes=[
            criar_verificacao(
                name="checa", expressao="produto.itens.length >= 3", escreve="decisao"
            ),
            criar_final(name="fim", desfecho="concluido"),
        ],
        edges=[PipelineEdge(source="checa", target="fim")],
        entry_nodes=["checa"],
        finish_nodes=["fim"],
        pipeline_id="ausente",
        state_channels=[StateChannel(name="produto"), StateChannel(name="decisao")],
    )

    resultado = pipeline.invoke("vai")

    assert resultado["failed"] is True
    checa = next(item for item in resultado["responses"] if item.node == "checa")
    assert "produto.itens.length" in checa.error
    assert resultado["decisao"] is None


def test_campo_ausente_pode_ser_tratado_como_falso() -> None:
    pipeline = PipelineFactory.create_graph(
        nodes=[
            criar_verificacao(
                name="checa",
                expressao="produto.itens.length >= 3",
                escreve="decisao",
                quando_ausente="falso",
            ),
            criar_final(name="fim", desfecho="concluido"),
        ],
        edges=[PipelineEdge(source="checa", target="fim")],
        entry_nodes=["checa"],
        finish_nodes=["fim"],
        pipeline_id="permissivo",
        state_channels=[StateChannel(name="produto"), StateChannel(name="decisao")],
    )

    resultado = pipeline.invoke("vai")

    assert resultado["failed"] is False
    assert resultado["decisao"]["resultado"] is False
    # mesmo no modo permissivo a auditoria não esconde o motivo
    assert resultado["decisao"]["caminhos_ausentes"] == ["produto.itens.length"]


def test_expressao_invalida_falha_na_construcao_nao_na_execucao() -> None:
    from app.expressions import ExpressaoInvalida

    with pytest.raises(ExpressaoInvalida):
        criar_verificacao(name="x", expressao="len(produto) > 1", escreve="d")


def test_estado_final_exige_desfecho_no_modelo() -> None:
    from app.domain import NodeVersion

    with pytest.raises(ValueError, match="precisa de desfecho"):
        NodeVersion(node_id="f", name="f", node_kind="final")


def test_visitas_maximas_exige_destino_de_escape() -> None:
    from app.domain import NodeVersion

    with pytest.raises(ValueError, match="ao_exceder_visitas"):
        NodeVersion(
            node_id="a",
            name="a",
            agent_id="ag",
            agent_version=1,
            llm_config_id="llm",
            llm_config_version=1,
            max_visits=3,
        )
