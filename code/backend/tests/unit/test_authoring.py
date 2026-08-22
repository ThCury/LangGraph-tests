"""Camada de autoria: atalho de schema e mensagens de erro.

A validação acontece no arranque da API, então a mensagem de erro é a única coisa que
quem escreveu o YAML vai ver. Cada teste aqui trava uma mensagem que aponta arquivo,
campo e correção.
"""

import json
from pathlib import Path

import pytest
import yaml

from app.authoring import ErroDeAutoria, compilar_catalogo
from app.authoring.compiler import compilar_agente, compilar_pipeline
from app.authoring.schema_shorthand import compilar_saida

CONFIG_ROOT = Path(__file__).parents[3] / "config"


AGENTE_MINIMO = {
    "agente": "meu_agente",
    "versao": 1,
    "llm": {"provedor": "fake", "modelo": "fake-1"},
    "instrucoes": "Responda em JSON.",
    "saida": {"texto": "texto"},
}


def agente(**mudancas):
    dados = {**AGENTE_MINIMO, **mudancas}
    return compilar_agente(dados, arquivo="agente.yaml", partition_id="default")


class TestAtalhoDeSchema:
    def test_forma_plana(self) -> None:
        esquema = compilar_saida(
            {"aprovado": "booleano", "motivo": "texto"}, arquivo="a.yaml"
        )
        assert esquema["type"] == "object"
        assert esquema["additionalProperties"] is False
        assert esquema["properties"] == {
            "aprovado": {"type": "boolean"},
            "motivo": {"type": "string"},
        }
        assert esquema["required"] == ["aprovado", "motivo"]

    def test_o_atalho_reproduz_o_schema_do_caveman(self) -> None:
        """O atalho tem de gerar exatamente o que o JSON Schema escrito à mão gerava."""
        esquema = compilar_saida(
            {
                "sounds": {
                    "tipo": "lista",
                    "de": "texto",
                    "valores": ["UGA", "GRR", "HMM", "ARR", "OGH", "AHH"],
                    "min_itens": 3,
                    "max_itens": 6,
                }
            },
            arquivo="gruk.yaml",
        )
        esperado = {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "sounds": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": ["UGA", "GRR", "HMM", "ARR", "OGH", "AHH"],
                    },
                    "minItems": 3,
                    "maxItems": 6,
                }
            },
            "required": ["sounds"],
        }
        assert json.loads(json.dumps(esquema, sort_keys=True)) == json.loads(
            json.dumps(esperado, sort_keys=True)
        )

    def test_campo_opcional_sai_de_required(self) -> None:
        esquema = compilar_saida(
            {"obrigatorio": "texto", "extra": {"tipo": "texto", "opcional": True}},
            arquivo="a.yaml",
        )
        assert esquema["required"] == ["obrigatorio"]

    def test_objeto_aninhado(self) -> None:
        esquema = compilar_saida(
            {"produto": {"tipo": "objeto", "campos": {"titulo": "texto"}}},
            arquivo="a.yaml",
        )
        produto = esquema["properties"]["produto"]
        assert produto["type"] == "object"
        assert produto["properties"]["titulo"] == {"type": "string"}

    def test_restricao_no_tipo_errado_sugere_a_certa(self) -> None:
        with pytest.raises(ErroDeAutoria, match="min_tamanho"):
            compilar_saida({"motivo": {"tipo": "texto", "min_itens": 3}}, arquivo="a.yaml")

    def test_tipo_desconhecido_lista_os_aceitos(self) -> None:
        with pytest.raises(ErroDeAutoria, match="tipos aceitos"):
            compilar_saida({"x": "inteiro_grande"}, arquivo="a.yaml")

    def test_chave_desconhecida_no_campo(self) -> None:
        with pytest.raises(ErroDeAutoria, match="chave desconhecida"):
            compilar_saida({"x": {"tipo": "texto", "minimo": 3}}, arquivo="a.yaml")

    def test_escapada_para_json_schema_cru(self) -> None:
        cru = {"type": "object", "properties": {"x": {"type": "string"}}}
        dados = {k: v for k, v in AGENTE_MINIMO.items() if k != "saida"}
        dados["saida_json_schema"] = cru
        agente_compilado, _ = compilar_agente(
            dados, arquivo="a.yaml", partition_id="default"
        )
        assert agente_compilado.response_schema == cru

    def test_saida_e_saida_json_schema_juntas_sao_recusadas(self) -> None:
        with pytest.raises(ErroDeAutoria, match="não as duas"):
            agente(saida_json_schema={"type": "object"})


class TestErrosDeAgente:
    def test_falta_de_saida(self) -> None:
        dados = {k: v for k, v in AGENTE_MINIMO.items() if k != "saida"}
        with pytest.raises(ErroDeAutoria, match="formato da resposta"):
            compilar_agente(dados, arquivo="a.yaml", partition_id="default")

    def test_falta_de_instrucoes(self) -> None:
        dados = {k: v for k, v in AGENTE_MINIMO.items() if k != "instrucoes"}
        with pytest.raises(ErroDeAutoria, match="instrucoes"):
            compilar_agente(dados, arquivo="a.yaml", partition_id="default")

    def test_chave_desconhecida_na_raiz(self) -> None:
        with pytest.raises(ErroDeAutoria, match="chave desconhecida: prompt"):
            agente(prompt="isto não existe")

    def test_credencial_em_texto_puro_e_recusada(self) -> None:
        with pytest.raises(ErroDeAutoria, match="env://"):
            agente(
                llm={
                    "provedor": "anthropic",
                    "modelo": "claude-haiku-4-5-20251001",
                    "parametros": {"api_key": "sk-segredo-em-texto"},
                }
            )

    def test_motivo_de_retentativa_desconhecido(self) -> None:
        with pytest.raises(ErroDeAutoria, match="motivos aceitos"):
            agente(tentativas={"maximo": 2, "repetir_em": ["timeout"]})


PIPELINE_MINIMA = {
    "pipeline": "minha_pipeline",
    "versao": 1,
    "inicial": "unico",
    "estados": [
        {"estado": "unico", "tipo": "agente", "agente": "meu_agente@1", "vai_para": "fim"},
        {"estado": "fim", "tipo": "final", "desfecho": "concluido"},
    ],
}


def pipeline(**mudancas):
    agente_compilado, _ = agente()
    dados = {**PIPELINE_MINIMA, **mudancas}
    return compilar_pipeline(
        dados,
        arquivo="pipeline.yaml",
        partition_id="default",
        agentes={("meu_agente", 1): agente_compilado},
    )


class TestErrosDePipeline:
    def test_agente_inexistente_lista_os_publicados(self) -> None:
        with pytest.raises(ErroDeAutoria, match="agentes publicados"):
            pipeline(
                estados=[
                    {
                        "estado": "unico",
                        "tipo": "agente",
                        "agente": "nao_existe@1",
                        "vai_para": "fim",
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ]
            )

    def test_referencia_sem_versao(self) -> None:
        with pytest.raises(ErroDeAutoria, match="nome@versao"):
            pipeline(
                estados=[
                    {"estado": "unico", "tipo": "agente", "agente": "meu_agente"},
                ]
            )

    def test_destino_inexistente(self) -> None:
        with pytest.raises(ErroDeAutoria, match="não existe"):
            pipeline(
                estados=[
                    {
                        "estado": "unico",
                        "tipo": "agente",
                        "agente": "meu_agente@1",
                        "vai_para": "fantasma",
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ]
            )

    def test_canal_nao_declarado_em_escreve(self) -> None:
        with pytest.raises(ErroDeAutoria, match="não foi declarado"):
            pipeline(
                estados=[
                    {
                        "estado": "unico",
                        "tipo": "agente",
                        "agente": "meu_agente@1",
                        "escreve": "produto",
                        "vai_para": "fim",
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ]
            )

    def test_visitas_maximas_sem_escape(self) -> None:
        with pytest.raises(ErroDeAutoria, match="ao_exceder_visitas"):
            pipeline(
                estados=[
                    {
                        "estado": "unico",
                        "tipo": "agente",
                        "agente": "meu_agente@1",
                        "visitas_maximas": 3,
                        "vai_para": "fim",
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ]
            )

    def test_expressao_com_raiz_desconhecida(self) -> None:
        with pytest.raises(ErroDeAutoria, match="não existe"):
            pipeline(
                estado={"decisao": {"tipo": "objeto"}},
                estados=[
                    {
                        "estado": "checa",
                        "tipo": "verificacao",
                        "expressao": "inventado.campo == true",
                        "escreve": "decisao",
                        "vai_para": "fim",
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ],
                inicial="checa",
            )

    def test_expressao_com_chamada_de_funcao(self) -> None:
        with pytest.raises(ErroDeAutoria, match="chamada de função"):
            pipeline(
                estado={"decisao": {"tipo": "objeto"}, "produto": {"tipo": "objeto"}},
                estados=[
                    {
                        "estado": "checa",
                        "tipo": "verificacao",
                        "expressao": "len(produto) > 1",
                        "escreve": "decisao",
                        "vai_para": "fim",
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ],
                inicial="checa",
            )

    def test_estado_repetido(self) -> None:
        with pytest.raises(ErroDeAutoria, match="repetido"):
            pipeline(
                estados=[
                    {"estado": "a", "tipo": "agente", "agente": "meu_agente@1", "vai_para": "fim"},
                    {"estado": "a", "tipo": "agente", "agente": "meu_agente@1", "vai_para": "fim"},
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ],
                inicial="a",
            )

    def test_pipeline_sem_estado_final(self) -> None:
        with pytest.raises(ErroDeAutoria, match="estado final"):
            pipeline(
                estados=[
                    {"estado": "a", "tipo": "agente", "agente": "meu_agente@1", "vai_para": "b"},
                    {"estado": "b", "tipo": "agente", "agente": "meu_agente@1", "vai_para": "a"},
                ],
                inicial="a",
            )

    def test_tipo_reservado_avisa_que_nao_esta_implementado(self) -> None:
        with pytest.raises(ErroDeAutoria, match="ainda não está implementado"):
            pipeline(
                estados=[
                    {"estado": "a", "tipo": "ferramenta", "vai_para": "fim"},
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ],
                inicial="a",
            )

    def test_canal_com_nome_reservado(self) -> None:
        with pytest.raises(ErroDeAutoria, match="reservado"):
            pipeline(estado={"messages": {"tipo": "lista", "reducer": "acumula"}})

    def test_estado_final_nao_pode_ter_transicao(self) -> None:
        with pytest.raises(ErroDeAutoria, match="não tem transição"):
            pipeline(
                estados=[
                    {"estado": "a", "tipo": "agente", "agente": "meu_agente@1", "vai_para": "fim"},
                    {
                        "estado": "fim",
                        "tipo": "final",
                        "desfecho": "ok",
                        "vai_para": "a",
                    },
                ],
                inicial="a",
            )


class TestTransicoesCondicionais:
    def test_se_e_senao(self) -> None:
        definicao, _ = pipeline(
            estado={"parecer": {"tipo": "objeto"}},
            estados=[
                {
                    "estado": "avalia",
                    "tipo": "agente",
                    "agente": "meu_agente@1",
                    "escreve": "parecer",
                    "vai_para": [
                        {"se": "parecer.aprovado == true", "para": "aprovado"},
                        {"senao": "recusado"},
                    ],
                },
                {"estado": "aprovado", "tipo": "final", "desfecho": "aprovado"},
                {"estado": "recusado", "tipo": "final", "desfecho": "recusado"},
            ],
            inicial="avalia",
        )
        por_destino = {edge.target: edge.condition for edge in definicao.edges}
        assert por_destino["aprovado"].expression == "parecer.aprovado == true"
        assert por_destino["recusado"] is None

    def test_dois_senao_sao_recusados(self) -> None:
        with pytest.raises(ErroDeAutoria, match="um senao"):
            pipeline(
                estados=[
                    {
                        "estado": "a",
                        "tipo": "agente",
                        "agente": "meu_agente@1",
                        "vai_para": [{"senao": "fim"}, {"senao": "fim"}],
                    },
                    {"estado": "fim", "tipo": "final", "desfecho": "ok"},
                ],
                inicial="a",
            )


class TestFormatoAntigo:
    def test_diretorio_antigo_e_avisado(self, tmp_path: Path) -> None:
        (tmp_path / "agents").mkdir()
        (tmp_path / "pipelines").mkdir()
        (tmp_path / "llms").mkdir()
        with pytest.raises(ErroDeAutoria, match="formato antigo"):
            compilar_catalogo(tmp_path)

    def test_diretorio_ausente_explica_o_que_criar(self, tmp_path: Path) -> None:
        with pytest.raises(ErroDeAutoria, match="diretório de configuração ausente"):
            compilar_catalogo(tmp_path)


def test_os_exemplos_reais_compilam() -> None:
    catalogo = compilar_catalogo(CONFIG_ROOT)
    assert {chave[0] for chave in catalogo.pipelines} == {
        "caveman_pipeline",
        "caveman_anthropic_pipeline",
        "review_chain",
        "monta_produto",
    }


def test_todo_arquivo_de_exemplo_e_yaml_valido() -> None:
    for caminho in sorted(CONFIG_ROOT.rglob("*.yaml")):
        conteudo = yaml.safe_load(caminho.read_text(encoding="utf-8"))
        assert isinstance(conteudo, dict), caminho.name
