from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator, SchemaError
from langchain_core.language_models import BaseChatModel

from app.domain import (
    AgentVersion,
    JoinPolicy,
    LLMConfigVersion,
    LLMProvider,
    NodeVersion,
    PipelineEdge,
    PipelineKind,
    PipelineLimits,
    PipelineVersion,
    RetryPolicy,
)
from app.node import NodeFactory
from app.orchestrator import FakeChatModel, LLMFactory
from app.pipeline import Pipeline, PipelineFactory

DefinitionKey = tuple[str, int]


@dataclass(frozen=True)
class Catalog:
    llms: dict[DefinitionKey, LLMConfigVersion]
    agents: dict[DefinitionKey, AgentVersion]
    nodes: dict[DefinitionKey, NodeVersion]
    pipelines: dict[DefinitionKey, PipelineVersion]

    def pipeline(self, pipeline_id: str, version: int | None = None) -> PipelineVersion:
        candidates = [
            definition
            for (item_id, _), definition in self.pipelines.items()
            if item_id == pipeline_id
        ]
        if not candidates:
            raise KeyError(f"Pipeline não encontrada: {pipeline_id}")
        if version is None:
            return max(candidates, key=lambda item: item.version)
        try:
            return self.pipelines[(pipeline_id, version)]
        except KeyError as exc:
            raise KeyError(f"Versão não encontrada: {pipeline_id}@{version}") from exc

    def build_pipeline(self, pipeline_id: str, version: int | None = None) -> Pipeline:
        """Build an executable graph from an immutable catalog version."""

        return build_pipeline(self, pipeline_id, version)

    def pipeline_snapshot(self, pipeline_id: str, version: int | None = None) -> dict[str, Any]:
        """Build a provider-independent snapshot without resolving runtime credentials."""

        return build_pipeline(
            self,
            pipeline_id,
            version,
            llm_builder=_validation_llm,
        ).snapshot()


class CatalogLoader:
    def __init__(self, config_dir: str | Path, *, partition_id: str = "default") -> None:
        self.root = Path(config_dir)
        self.partition_id = partition_id

    def load(self) -> Catalog:
        schemas = {
            path.stem: json.loads(path.read_text(encoding="utf-8"))
            for path in self._files("schemas", "*.json")
        }
        llms = _index(map(self._llm, self._yaml("llms")), "LLM")
        agents = _index(
            (self._agent(payload, schemas) for payload in self._yaml("agents")),
            "agente",
        )
        nodes = _index(
            (self._node(payload) for payload in self._yaml("nodes")),
            "node",
        )
        pipelines = _index(
            (self._pipeline(payload, nodes) for payload in self._yaml("pipelines")),
            "pipeline",
        )
        catalog = Catalog(llms=llms, agents=agents, nodes=nodes, pipelines=pipelines)
        self._validate_refs(catalog)
        self._validate_pipelines(catalog)
        return catalog

    def _files(self, directory: str, pattern: str) -> list[Path]:
        path = self.root / directory
        if not path.exists():
            raise FileNotFoundError(f"Diretório de configuração ausente: {path}")
        return sorted(path.glob(pattern))

    def _yaml(self, directory: str) -> list[dict[str, Any]]:
        payloads = []
        for path in self._files(directory, "*.yaml"):
            value = yaml.safe_load(path.read_text(encoding="utf-8"))
            if not isinstance(value, dict):
                raise ValueError(f"Configuração precisa ser um objeto: {path}")
            payloads.append(value)
        return payloads

    def _llm(self, value: dict[str, Any]) -> LLMConfigVersion:
        parameters = dict(value.get("parameters", {}))
        return LLMConfigVersion(
            **_version_metadata(value),
            partition_id=self.partition_id,
            llm_config_id=value["id"],
            version=value["version"],
            name=value.get("name", value["id"]),
            provider=value["provider"],
            model=value["model"],
            endpoint=value.get("endpoint"),
            credential_ref=value.get("credential_ref"),
            temperature=parameters.pop("temperature", None),
            max_tokens=parameters.pop("max_tokens", None),
            timeout_seconds=parameters.pop("timeout_seconds", 60),
            parameters=parameters,
        )

    def _agent(
        self,
        value: dict[str, Any],
        schemas: dict[str, dict[str, Any]],
    ) -> AgentVersion:
        schema_ref = value["response_schema_ref"]
        try:
            schema = schemas[schema_ref]
        except KeyError as exc:
            raise ValueError(f"Schema não encontrado: {schema_ref}") from exc
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError as exc:
            raise ValueError(f"JSON Schema inválido em {schema_ref}: {exc.message}") from exc
        return AgentVersion(
            **_version_metadata(value),
            partition_id=self.partition_id,
            agent_id=value["id"],
            version=value["version"],
            name=value.get("name", value["id"]),
            description=value.get("description", ""),
            system_prompt=value["system_prompt"],
            extra_prompts=value.get("extra_prompts", []),
            response_schema=schema,
            retry_policy=RetryPolicy.model_validate(value.get("retry_policy", {})),
        )

    def _node(self, value: dict[str, Any]) -> NodeVersion:
        agent_id, agent_version = parse_ref(value["agent_ref"])
        llm_id, llm_version = parse_ref(value["llm_ref"])
        return NodeVersion(
            **_version_metadata(value),
            partition_id=self.partition_id,
            node_id=value["id"],
            version=value["version"],
            name=value.get("name", value["id"]),
            agent_id=agent_id,
            agent_version=agent_version,
            llm_config_id=llm_id,
            llm_config_version=llm_version,
            input_policy=value.get("input_policy", "include"),
            context_prompt=value.get("context_prompt"),
            constant_trigger=value.get("constant_trigger"),
            timeout_seconds=value.get("timeout_seconds", 60),
        )

    def _pipeline(
        self,
        value: dict[str, Any],
        nodes: dict[DefinitionKey, NodeVersion],
    ) -> PipelineVersion:
        node_definitions = []
        for reference in value["nodes"]:
            key = parse_ref(reference)
            try:
                node_definitions.append(nodes[key])
            except KeyError as exc:
                raise ValueError(f"Node não encontrado: {reference}") from exc
        edges = [
            PipelineEdge.model_validate(edge)
            if isinstance(edge, dict)
            else PipelineEdge(source=edge[0], target=edge[1])
            for edge in value.get("edges", [])
        ]
        return PipelineVersion(
            **_version_metadata(value),
            partition_id=self.partition_id,
            pipeline_id=value["id"],
            version=value["version"],
            name=value.get("name", value["id"]),
            kind=value.get("kind", "graph"),
            nodes=node_definitions,
            edges=edges,
            entry_nodes=value["entry_nodes"],
            finish_nodes=value["finish_nodes"],
            join_policies={
                target: JoinPolicy(policy)
                for target, policy in value.get("join_policies", {}).items()
            },
            limits=PipelineLimits.model_validate(value.get("limits", {})),
        )

    @staticmethod
    def _validate_refs(catalog: Catalog) -> None:
        for node in catalog.nodes.values():
            if (node.agent_id, node.agent_version) not in catalog.agents:
                raise ValueError(f"Agente ausente para node {node.node_id}")
            if (node.llm_config_id, node.llm_config_version) not in catalog.llms:
                raise ValueError(f"LLM ausente para node {node.node_id}")

    @staticmethod
    def _validate_pipelines(catalog: Catalog) -> None:
        for definition in catalog.pipelines.values():
            names = [node.name for node in definition.nodes]
            if definition.kind is PipelineKind.SINGLE_NODE:
                if definition.entry_nodes != names or definition.finish_nodes != names:
                    raise ValueError(
                        f"Pipeline {definition.pipeline_id} single_node deve iniciar e terminar "
                        f"em {names[0]}"
                    )
            elif definition.kind is PipelineKind.CHAIN:
                expected = list(zip(names, names[1:], strict=False))
                actual = [(edge.source, edge.target) for edge in definition.edges]
                if (
                    definition.entry_nodes != names[:1]
                    or definition.finish_nodes != names[-1:]
                    or actual != expected
                    or any(edge.condition is not None for edge in definition.edges)
                ):
                    raise ValueError(
                        f"Pipeline {definition.pipeline_id} chain diverge da ordem declarada "
                        "em nodes"
                    )
            # Building invokes the same reachability/cycle/router validation used by the worker.
            build_pipeline(
                catalog,
                definition.pipeline_id,
                definition.version,
                llm_builder=_validation_llm,
            )


def build_pipeline(
    catalog: Catalog,
    pipeline_id: str,
    version: int | None = None,
    *,
    llm_builder: Callable[[LLMConfigVersion], BaseChatModel] = LLMFactory.create,
) -> Pipeline:
    definition = catalog.pipeline(pipeline_id, version)
    runtime_nodes = []
    for node in definition.nodes:
        agent = catalog.agents[(node.agent_id, node.agent_version)]
        llm_config = catalog.llms[(node.llm_config_id, node.llm_config_version)]
        if llm_config.provider is LLMProvider.OLLAMA:
            llm_config = llm_config.model_copy(
                update={"parameters": {**llm_config.parameters, "format": agent.response_schema}}
            )
        llm = llm_builder(llm_config)
        runtime_nodes.append(
            NodeFactory.create(
                name=node.name,
                node_id=node.node_id,
                version=node.version,
                agent=agent,
                llm=llm,
                llm_config=llm_config,
                input_policy=node.input_policy,
                context_prompt=node.context_prompt,
                constant_trigger=node.constant_trigger,
                timeout_seconds=node.timeout_seconds,
            )
        )
    by_name = {node.name: node for node in runtime_nodes}
    ordered = [by_name[node.name] for node in definition.nodes]
    if definition.kind is PipelineKind.SINGLE_NODE:
        runtime = PipelineFactory.create_node(
            ordered[0],
            pipeline_id=definition.pipeline_id,
            version=definition.version,
            limits=definition.limits,
        )
    elif definition.kind is PipelineKind.CHAIN:
        runtime = PipelineFactory.create_chain(
            ordered,
            pipeline_id=definition.pipeline_id,
            version=definition.version,
            limits=definition.limits,
        )
    else:
        runtime = PipelineFactory.create_graph(
            nodes=ordered,
            edges=definition.edges,
            entry_nodes=definition.entry_nodes,
            finish_nodes=definition.finish_nodes,
            pipeline_id=definition.pipeline_id,
            name=definition.name,
            version=definition.version,
            join_policies=definition.join_policies,
            limits=definition.limits,
        )
    return replace(runtime, definition=definition)


def _validation_llm(_: LLMConfigVersion) -> BaseChatModel:
    """Validate graph topology without resolving credentials or contacting providers."""

    return FakeChatModel(responses=['{"answer":"catalog-validation"}'])


def parse_ref(value: str) -> DefinitionKey:
    try:
        item_id, raw_version = value.rsplit("@", 1)
        return item_id, int(raw_version)
    except (ValueError, AttributeError) as exc:
        raise ValueError(f"Referência inválida: {value!r}; esperado id@version") from exc


def item_key(value: Any) -> DefinitionKey:
    # Node definitions also contain ``agent_id`` and ``llm_config_id`` references,
    # therefore checking attributes generically can key a node under its dependency.
    identifiers = {
        LLMConfigVersion: "llm_config_id",
        AgentVersion: "agent_id",
        NodeVersion: "node_id",
        PipelineVersion: "pipeline_id",
    }
    for definition_type, attribute in identifiers.items():
        if isinstance(value, definition_type):
            return getattr(value, attribute), value.version
    raise TypeError(f"Definição sem identificador reconhecido: {type(value).__name__}")


def _index(values: Any, label: str) -> dict[DefinitionKey, Any]:
    indexed: dict[DefinitionKey, Any] = {}
    for value in values:
        key = item_key(value)
        if key in indexed:
            raise ValueError(f"Versão duplicada de {label}: {key[0]}@{key[1]}")
        indexed[key] = value
    return indexed


def _version_metadata(value: dict[str, Any]) -> dict[str, Any]:
    """Keep YAML seed checksums stable across restarts.

    Published definitions are immutable, so an omitted timestamp must not become
    ``now()`` every time the process starts.
    """

    raw_created_at = value.get("created_at")
    if raw_created_at is None:
        created_at = datetime(2000, 1, 1, tzinfo=UTC)
    elif isinstance(raw_created_at, datetime):
        created_at = raw_created_at
    else:
        created_at = datetime.fromisoformat(str(raw_created_at).replace("Z", "+00:00"))
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    return {
        "created_at": created_at,
        "created_by": value.get("created_by", "yaml-seed"),
    }
