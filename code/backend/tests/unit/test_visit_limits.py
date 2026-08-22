"""O ciclo pedido pelo usuário, ponta a ponta.

``inicial -> analisando briefing e montando produto -> avaliando produto ->
recusado ou aprovado``, com volta em caso de recusa e limite de tentativas.

O ponto que este arquivo trava: esgotar o limite de voltas produz **desfecho nomeado
com a execução concluída**, não falha. Hoje, estourar ``max_iterations`` marca a run
como ``failed``, o que é indistinguível de um erro de verdade.
"""

from app.agents import AgentFactory
from app.domain import (
    LLMConfigVersion,
    PipelineEdge,
    PipelineLimits,
    RetryPolicy,
    RouteCondition,
    StateChannel,
)
from app.node import NodeFactory, criar_final, criar_verificacao
from app.orchestrator import LLMFactory
from app.pipeline import PipelineFactory

PRODUTO = {
    "type": "object",
    "additionalProperties": False,
    "properties": {"titulo": {"type": "string"}},
    "required": ["titulo"],
}

PARECER = {
    "type": "object",
    "additionalProperties": False,
    "properties": {"aprovado": {"type": "boolean"}, "motivo": {"type": "string"}},
    "required": ["aprovado", "motivo"],
}


def agente(nome: str, schema: dict, respostas: list[str], **extra):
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
            name=nome,
            system_prompt="Responda JSON.",
            response_schema=schema,
            retry_policy=RetryPolicy(max_attempts=1),
        ),
        llm=LLMFactory.create(config),
        llm_config=config,
        **extra,
    )


def montar(pareceres: list[str], *, visitas_maximas: int = 3):
    """Monta o grafo do exemplo.

    ``pareceres`` é a sequência de respostas do avaliador: cada recusa manda a máquina
    voltar para ``monta_produto``.
    """
    return PipelineFactory.create_graph(
        nodes=[
            agente(
                "monta_produto",
                PRODUTO,
                ['{"titulo":"Seguro Vida"}'] * 6,
                reads=["entrada", "criticas:ultimos_2"],
                writes="produto",
                max_visits=visitas_maximas,
                on_visits_exceeded="recusado",
            ),
            agente(
                "avalia_produto",
                PARECER,
                pareceres,
                reads=["entrada", "produto"],
                writes="parecer",
            ),
            criar_verificacao(
                name="decide",
                expressao="parecer.aprovado == true",
                escreve="decisao",
            ),
            criar_final(name="aprovado", desfecho="aprovado", mensagem="Produto aprovado."),
            criar_final(
                name="recusado",
                desfecho="recusado",
                mensagem="Não convergiu no limite de tentativas.",
            ),
        ],
        edges=[
            PipelineEdge(source="monta_produto", target="avalia_produto"),
            PipelineEdge(source="avalia_produto", target="decide"),
            PipelineEdge(
                source="decide",
                target="aprovado",
                condition=RouteCondition(expression="decisao.resultado == true"),
            ),
            # a volta: recusado leva de novo ao estado que monta o produto
            PipelineEdge(source="decide", target="monta_produto"),
        ],
        entry_nodes=["monta_produto"],
        finish_nodes=["aprovado", "recusado"],
        pipeline_id="monta_produto",
        state_channels=[
            StateChannel(name="produto"),
            StateChannel(name="parecer"),
            StateChannel(name="decisao"),
            StateChannel(name="criticas", type="lista", reducer="acumula"),
        ],
        limits=PipelineLimits(max_iterations=40, max_duration_seconds=30),
    )


RECUSA = '{"aprovado":false,"motivo":"faltou publico-alvo"}'
APROVACAO = '{"aprovado":true,"motivo":"ok"}'


def test_aprova_na_primeira_volta() -> None:
    resultado = montar([APROVACAO]).invoke({"prompt": "briefing longo o suficiente"})

    percorridos = [item.node for item in resultado["responses"]]
    assert percorridos == ["monta_produto", "avalia_produto", "decide", "aprovado"]
    assert resultado["desfecho"]["desfecho"] == "aprovado"
    assert resultado["failed"] is False
    assert resultado["node_visits"]["monta_produto"] == 1


def test_recusa_volta_e_aprova_na_segunda() -> None:
    resultado = montar([RECUSA, APROVACAO]).invoke({"prompt": "briefing longo o suficiente"})

    percorridos = [item.node for item in resultado["responses"]]
    assert percorridos == [
        "monta_produto",
        "avalia_produto",
        "decide",
        "monta_produto",
        "avalia_produto",
        "decide",
        "aprovado",
    ]
    assert resultado["node_visits"]["monta_produto"] == 2
    assert resultado["desfecho"]["desfecho"] == "aprovado"
    assert resultado["failed"] is False


def test_limite_de_voltas_leva_a_recusado_e_a_run_conclui() -> None:
    resultado = montar([RECUSA] * 6, visitas_maximas=3).invoke(
        {"prompt": "briefing longo o suficiente"}
    )

    assert resultado["node_visits"]["monta_produto"] == 3
    assert resultado["desfecho"]["desfecho"] == "recusado"
    assert resultado["desfecho"]["mensagem"] == "Não convergiu no limite de tentativas."
    # o ponto central: limite esgotado é conclusão com desfecho, não falha
    assert resultado["failed"] is False
    assert [item.node for item in resultado["responses"]][-1] == "recusado"


def test_o_prompt_nao_cresce_entre_as_voltas() -> None:
    resultado = montar([RECUSA] * 6, visitas_maximas=3).invoke(
        {"prompt": "briefing longo o suficiente"}
    )

    montagens = [item for item in resultado["responses"] if item.node == "monta_produto"]
    assert len(montagens) == 3
    tamanhos = [len(item.prompt) for item in montagens]
    # o número de mensagens do prompt é o mesmo em toda volta: o estado viaja pelos
    # canais declarados, não pelo histórico acumulado
    assert len(set(tamanhos)) == 1, tamanhos
