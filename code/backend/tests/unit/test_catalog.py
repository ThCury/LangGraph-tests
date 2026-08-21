from dataclasses import replace
from pathlib import Path

from app.application.configuration.catalog import CatalogLoader
from app.application.configuration.seeder import catalog_seed_records
from app.domain import InputPolicy, LLMProvider, PipelineKind

CONFIG_ROOT = Path(__file__).parents[3] / "config"


def test_example_catalog_loads_all_versioned_references() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()

    llm = catalog.llms[("qwen_caveman", 1)]
    agent = catalog.agents[("gruk", 1)]
    node = catalog.nodes[("gruk_node", 1)]
    pipeline = catalog.pipelines[("caveman_pipeline", 1)]

    assert llm.provider is LLMProvider.OLLAMA
    assert node.agent_id == agent.agent_id
    assert node.llm_config_id == llm.llm_config_id
    assert node.input_policy is InputPolicy.IGNORE_USER
    assert pipeline.kind is PipelineKind.SINGLE_NODE


def test_example_catalog_builds_immutable_runtime_snapshot() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()
    runtime = catalog.build_pipeline("caveman_pipeline", 1)

    snapshot = runtime.snapshot()

    assert snapshot["pipeline"]["pipeline_id"] == "caveman_pipeline"
    assert snapshot["agents"][0]["agent_id"] == "gruk"
    assert snapshot["llm_configs"][0]["llm_config_id"] == "qwen_caveman"
    assert "credential_ref" in snapshot["llm_configs"][0]


def test_anthropic_caveman_pipeline_reuses_gruk_without_resolving_secret(
    monkeypatch,
) -> None:
    monkeypatch.delenv("CLAUDE_API_KEY", raising=False)

    catalog = CatalogLoader(CONFIG_ROOT).load()
    llm = catalog.llms[("claude_caveman", 1)]
    node = catalog.nodes[("gruk_anthropic_node", 1)]
    pipeline = catalog.pipelines[("caveman_anthropic_pipeline", 1)]

    assert llm.provider is LLMProvider.ANTHROPIC
    assert llm.credential_ref == "env://CLAUDE_API_KEY"
    assert llm.model == "claude-haiku-4-5-20251001"
    assert node.agent_id == "gruk"
    assert node.llm_config_id == "claude_caveman"
    assert node.input_policy is InputPolicy.IGNORE_USER
    assert pipeline.kind is PipelineKind.SINGLE_NODE


def test_yaml_seed_metadata_and_checksums_are_stable_between_restarts() -> None:
    first = CatalogLoader(CONFIG_ROOT).load()
    second = CatalogLoader(CONFIG_ROOT).load()

    first_records = catalog_seed_records(first)
    second_records = catalog_seed_records(second)

    assert [item.definition.checksum for item in first_records] == [
        item.definition.checksum for item in second_records
    ]
    assert {item.definition.created_by for item in first_records} == {"yaml-seed"}
    assert first.pipelines[("caveman_pipeline", 1)].created_at == second.pipelines[
        ("caveman_pipeline", 1)
    ].created_at


def test_seed_checksum_changes_when_an_immutable_name_changes() -> None:
    catalog = CatalogLoader(CONFIG_ROOT).load()
    agent = catalog.agents[("gruk", 1)].model_copy(update={"name": "Gruk novo"})
    changed = replace(catalog, agents={**catalog.agents, ("gruk", 1): agent})

    original = {
        (item.kind, item.definition.definition_id): item.definition.checksum
        for item in catalog_seed_records(catalog)
    }
    altered = {
        (item.kind, item.definition.definition_id): item.definition.checksum
        for item in catalog_seed_records(changed)
    }

    assert original[("agent", "gruk")] != altered[("agent", "gruk")]
