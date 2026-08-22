"""Canais de estado declarados pela pipeline.

O critério que importa aqui é o da fase R1 do plano de refatoração: duas pipelines com
conjuntos de canais diferentes executam no mesmo processo, sem nenhuma definição de
estado escrita à mão em Python.
"""

import pytest

from app.agents import AgentFactory, PromptComposer
from app.domain import ChannelReducer, LLMConfigVersion, RetryPolicy, StateChannel
from app.node import NodeFactory, NodeState
from app.orchestrator import LLMFactory
from app.pipeline import PipelineFactory
from app.state import StateFactory, valores_iniciais
from app.state.channels import REDUCERS, validar_canais

SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "properties": {"texto": {"type": "string"}},
    "required": ["texto"],
}


def no(nome: str, respostas: list[str], **extra):
    config = LLMConfigVersion(
        llm_config_id=f"fake_{nome}",
        name="Fake",
        provider="fake",
        model="fake-1",
        parameters={"responses": respostas, "input_tokens": 5, "output_tokens": 5},
    )
    agente = AgentFactory.create(
        name=nome,
        system_prompt="Responda em JSON.",
        response_schema=SCHEMA,
        retry_policy=RetryPolicy(max_attempts=max(1, len(respostas))),
    )
    return NodeFactory.create(
        name=nome, agent=agente, llm=LLMFactory.create(config), llm_config=config, **extra
    )


class TestReducers:
    @pytest.mark.parametrize(
        ("reducer", "esquerda", "direita", "esperado"),
        [
            (ChannelReducer.SUBSTITUI, {"a": 1}, {"b": 2}, {"b": 2}),
            (ChannelReducer.SUBSTITUI, "antigo", None, None),
            (ChannelReducer.ACUMULA, ["a"], ["b"], ["a", "b"]),
            (ChannelReducer.ACUMULA, None, "x", ["x"]),
            (ChannelReducer.ACUMULA, ["a"], None, ["a"]),
            (ChannelReducer.MESCLA, {"a": 1}, {"b": 2}, {"a": 1, "b": 2}),
            (ChannelReducer.MESCLA, {"a": 1}, {"a": 9}, {"a": 9}),
            (ChannelReducer.SOMA, 2, 3, 5),
            (ChannelReducer.SOMA, None, 3, 3),
            (ChannelReducer.MAXIMO, 5, 2, 5),
            (ChannelReducer.MAXIMO, None, 2, 2),
        ],
    )
    def test_combinacao(self, reducer, esquerda, direita, esperado) -> None:
        assert REDUCERS[reducer](esquerda, direita) == esperado

    def test_valores_iniciais_por_reducer(self) -> None:
        canais = [
            StateChannel(name="obj"),
            StateChannel(name="lista", type="lista", reducer="acumula"),
            StateChannel(name="mapa", type="objeto", reducer="mescla"),
            StateChannel(name="total", type="inteiro", reducer="soma"),
        ]
        assert valores_iniciais(canais) == {
            "obj": None,
            "lista": [],
            "mapa": {},
            "total": 0,
        }


class TestValidacao:
    def test_nome_reservado_e_recusado(self) -> None:
        with pytest.raises(ValueError, match="reservado"):
            validar_canais([StateChannel(name="messages")])
        with pytest.raises(ValueError, match="reservado"):
            validar_canais([StateChannel(name="entrada")])

    def test_nome_duplicado_e_recusado(self) -> None:
        with pytest.raises(ValueError, match="mais de uma vez"):
            validar_canais([StateChannel(name="produto"), StateChannel(name="produto")])

    def test_reducer_incompativel_com_tipo(self) -> None:
        with pytest.raises(ValueError, match="acumula exige tipo lista"):
            StateChannel(name="x", type="objeto", reducer="acumula")
        with pytest.raises(ValueError, match="mescla exige tipo objeto"):
            StateChannel(name="x", type="lista", reducer="mescla")
        with pytest.raises(ValueError, match="exige tipo numero ou inteiro"):
            StateChannel(name="x", type="texto", reducer="soma")


class TestStateFactory:
    def test_sem_canais_devolve_o_estado_de_plataforma(self) -> None:
        assert StateFactory.construir([]) is NodeState

    def test_canais_declarados_entram_no_tipo(self) -> None:
        tipo = StateFactory.construir(
            [
                StateChannel(name="produto"),
                StateChannel(name="criticas", type="lista", reducer="acumula"),
            ]
        )
        assert tipo is not NodeState
        assert {"produto", "criticas"} <= set(tipo.__annotations__)
        assert {"messages", "responses", "usage", "node_visits"} <= set(tipo.__annotations__)

    def test_mesmos_canais_reaproveitam_o_tipo(self) -> None:
        canais = [StateChannel(name="produto")]
        assert StateFactory.construir(canais) is StateFactory.construir(list(canais))


def test_duas_pipelines_com_canais_diferentes_no_mesmo_processo() -> None:
    """Critério de saída da fase R1."""
    primeira = PipelineFactory.create_graph(
        nodes=[no("a", ['{"texto":"um"}'], writes="produto")],
        edges=[],
        entry_nodes=["a"],
        finish_nodes=["a"],
        pipeline_id="p1",
        state_channels=[StateChannel(name="produto")],
    )
    segunda = PipelineFactory.create_graph(
        nodes=[no("b", ['{"texto":"dois"}'], writes="parecer")],
        edges=[],
        entry_nodes=["b"],
        finish_nodes=["b"],
        pipeline_id="p2",
        state_channels=[
            StateChannel(name="parecer"),
            StateChannel(name="criticas", type="lista", reducer="acumula"),
        ],
    )

    r1 = primeira.invoke("vai")
    r2 = segunda.invoke("vai")

    assert r1["produto"] == {"texto": "um"}
    assert "parecer" not in r1
    assert r2["parecer"] == {"texto": "dois"}
    assert r2["criticas"] == []
    assert "produto" not in r2


def test_canal_acumula_soma_as_voltas() -> None:
    pipeline = PipelineFactory.create_graph(
        nodes=[no("a", ['{"texto":"um"}'], writes="criticas")],
        edges=[],
        entry_nodes=["a"],
        finish_nodes=["a"],
        pipeline_id="acc",
        state_channels=[StateChannel(name="criticas", type="lista", reducer="acumula")],
    )
    resultado = pipeline.invoke({"prompt": "vai", "criticas": ["anterior"]})
    assert resultado["criticas"] == ["anterior", {"texto": "um"}]


def test_node_que_falha_nao_escreve_no_canal() -> None:
    pipeline = PipelineFactory.create_graph(
        nodes=[no("a", ["nao-json"], writes="produto")],
        edges=[],
        entry_nodes=["a"],
        finish_nodes=["a"],
        pipeline_id="falha",
        state_channels=[StateChannel(name="produto")],
    )
    resultado = pipeline.invoke("vai")
    assert resultado["failed"] is True
    assert resultado["produto"] is None


class TestPromptNaoCresceComOsCanais:
    def test_le_substitui_o_historico(self) -> None:
        alvo = no("alvo", ['{"texto":"ok"}'], reads=["parecer"])
        anteriores = [
            PromptComposer.compose(alvo.agent, alvo.definition, user_input="x")[0]
            for _ in range(3)
        ]
        def compor(voltas: int) -> list:
            return PromptComposer.compose(
                alvo.agent,
                alvo.definition,
                user_input="entrada",
                previous_messages=anteriores * voltas,
                canais={"parecer": {"motivo": "faltou publico"}},
            )

        curto, longo = compor(1), compor(30)
        assert "faltou publico" in str(PromptComposer.serialize(curto))
        # o tamanho do prompt não depende do número de voltas: é isso que impede o
        # ciclo de estourar a janela do modelo e o orçamento de tokens
        assert len(curto) == len(longo) == 4

    def test_sem_le_o_historico_e_preservado(self) -> None:
        alvo = no("alvo2", ['{"texto":"ok"}'])
        anteriores = PromptComposer.compose(alvo.agent, alvo.definition, user_input="x")
        com_historico = PromptComposer.compose(
            alvo.agent,
            alvo.definition,
            user_input="entrada",
            previous_messages=anteriores,
        )
        sem_historico = PromptComposer.compose(alvo.agent, alvo.definition, user_input="entrada")
        assert len(com_historico) > len(sem_historico)

    def test_ultimos_n_limita_um_canal_que_acumula(self) -> None:
        alvo = no("alvo3", ['{"texto":"ok"}'], reads=["criticas:ultimos_2"])
        mensagens = PromptComposer.compose(
            alvo.agent,
            alvo.definition,
            user_input="entrada",
            canais={"criticas": ["c1", "c2", "c3", "c4"]},
        )
        corpo = str(PromptComposer.serialize(mensagens))
        assert "c3" in corpo and "c4" in corpo
        assert "c1" not in corpo and "c2" not in corpo
