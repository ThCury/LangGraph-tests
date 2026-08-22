"""Carga do catálogo a partir dos arquivos de autoria.

Os testes usam os YAMLs reais de ``code/config``: se o formato de autoria quebrar, é
aqui que aparece primeiro.
"""

from dataclasses import replace
from pathlib import Path

from app.application.configuration.catalog import CatalogLoader
from app.application.configuration.seeder import catalog_seed_records
from app.domain import InputPolicy, LLMProvider, NodeKind

CONFIG_ROOT = Path(__file__).parents[3] / "config"


def test_um_arquivo_por_agente_produz_agente_e_llm() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()

    agent = catalog.agents[("gruk", 2)]
    # A LLM é declarada dentro do arquivo do agente e recebe id derivado.
    llm = catalog.llms[("gruk_llm", 2)]

    assert llm.provider is LLMProvider.OLLAMA
    assert llm.model == "qwen3:8b"
    assert llm.temperature == 1.2
    assert llm.parameters["top_p"] == 0.95
    # O schema de saída é compilado do atalho `saida:`.
    assert agent.response_schema["properties"]["sounds"]["minItems"] == 3
    assert agent.response_schema["properties"]["sounds"]["items"]["enum"][0] == "UGA"
    assert agent.retry_policy.max_attempts == 2


def test_saida_estruturada_do_ollama_entra_na_definicao_publicada() -> None:
    """O parâmetro ``format`` é carimbado na compilação, não na montagem do grafo.

    Antes ele era injetado em ``build_pipeline``, fora da definição publicada — o que
    significava que o valor efetivamente enviado ao provedor não estava no checksum.
    """
    catalog = CatalogLoader(CONFIG_ROOT).load()
    llm = catalog.llms[("gruk_llm", 2)]
    agent = catalog.agents[("gruk", 2)]

    assert llm.parameters["format"] == agent.response_schema


def test_estados_da_pipeline_viram_nodes_com_tipo() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()
    pipeline = catalog.pipelines[("caveman_pipeline", 2)]

    por_nome = {node.name: node for node in pipeline.nodes}
    assert por_nome["gruk_fala"].node_kind is NodeKind.AGENTE
    assert por_nome["gruk_fala"].agent_id == "gruk"
    assert por_nome["gruk_fala"].input_policy is InputPolicy.IGNORE_USER
    assert por_nome["pronto"].node_kind is NodeKind.FINAL
    assert por_nome["pronto"].outcome == "concluido"
    assert pipeline.entry_nodes == ["gruk_fala"]
    assert pipeline.finish_nodes == ["pronto"]


def test_snapshot_imutavel_da_pipeline() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()

    snapshot = catalog.build_pipeline("caveman_pipeline", 2).snapshot()

    assert snapshot["pipeline"]["pipeline_id"] == "caveman_pipeline"
    assert snapshot["agents"][0]["agent_id"] == "gruk"
    assert snapshot["llm_configs"][0]["llm_config_id"] == "gruk_llm"
    assert "credential_ref" in snapshot["llm_configs"][0]


def test_o_estado_pode_sobrescrever_a_llm_do_agente_sem_resolver_segredo(monkeypatch) -> None:
    """Duas pipelines compartilham o agente Gruk com provedores diferentes.

    Sem o override por estado, o prompt do Gruk teria de ser duplicado em dois arquivos.
    """
    monkeypatch.delenv("CLAUDE_API_KEY", raising=False)

    catalog = CatalogLoader(CONFIG_ROOT).load()
    llm = catalog.llms[("caveman_anthropic_pipeline_gruk_fala_llm", 2)]
    pipeline = catalog.pipelines[("caveman_anthropic_pipeline", 2)]
    estado = next(node for node in pipeline.nodes if node.name == "gruk_fala")

    assert llm.provider is LLMProvider.ANTHROPIC
    assert llm.credential_ref == "env://CLAUDE_API_KEY"
    assert llm.model == "claude-haiku-4-5-20251001"
    # o agente é o mesmo das duas pipelines
    assert estado.agent_id == "gruk"
    assert estado.agent_version == 2
    assert estado.llm_config_id == "caveman_anthropic_pipeline_gruk_fala_llm"
    assert catalog.pipelines[("caveman_pipeline", 2)].nodes[0].llm_config_id == "gruk_llm"


def test_ciclo_com_verificacao_e_limite_de_visitas_carrega() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()
    pipeline = catalog.pipelines[("monta_produto", 1)]

    por_nome = {node.name: node for node in pipeline.nodes}
    monta = por_nome["monta_produto"]
    decide = por_nome["decide"]

    assert monta.reads == ["entrada", "parecer"]
    assert monta.writes == "produto"
    assert monta.max_visits == 3
    assert monta.on_visits_exceeded == "recusado"
    assert decide.node_kind is NodeKind.VERIFICACAO
    assert decide.expression == "parecer.aprovado == true"
    assert decide.writes == "decisao"
    assert {canal.name for canal in pipeline.state_channels} == {
        "produto",
        "parecer",
        "decisao",
    }
    assert pipeline.input_schema is not None
    assert pipeline.input_schema["properties"]["briefing"]["minLength"] == 20
    # a volta e a saída condicional
    transicoes = {(edge.source, edge.target): edge.condition for edge in pipeline.edges}
    assert transicoes[("decide", "monta_produto")] is None
    assert transicoes[("decide", "aprovado")].expression == "decisao.resultado == true"


def test_yaml_seed_metadata_and_checksums_are_stable_between_restarts() -> None:
    """Checksum estável entre arranques.

    Se ``created_at`` variasse, o seeder recusaria a própria definição no segundo boot e
    a API não subiria.
    """
    first = CatalogLoader(CONFIG_ROOT).load()
    second = CatalogLoader(CONFIG_ROOT).load()

    first_records = catalog_seed_records(first)
    second_records = catalog_seed_records(second)

    assert [item.definition.checksum for item in first_records] == [
        item.definition.checksum for item in second_records
    ]
    assert {item.definition.created_by for item in first_records} == {"yaml-seed"}
    assert (
        first.pipelines[("caveman_pipeline", 2)].created_at
        == second.pipelines[("caveman_pipeline", 2)].created_at
    )


def test_seed_checksum_changes_when_an_immutable_name_changes() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()
    agent = catalog.agents[("gruk", 2)].model_copy(update={"name": "Gruk novo"})
    changed = replace(catalog, agents={**catalog.agents, ("gruk", 2): agent})

    original = {
        (item.kind, item.definition.definition_id): item.definition.checksum
        for item in catalog_seed_records(catalog)
    }
    altered = {
        (item.kind, item.definition.definition_id): item.definition.checksum
        for item in catalog_seed_records(changed)
    }

    assert original[("agent", "gruk")] != altered[("agent", "gruk")]
