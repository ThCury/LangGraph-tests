from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from langchain_core.language_models import BaseChatModel

from app.authoring import compilar_catalogo
from app.domain import (
    AgentVersion,
    LLMConfigVersion,
    NodeKind,
    NodeVersion,
    PipelineKind,
    PipelineVersion,
)
from app.node import NodeFactory, criar_final, criar_verificacao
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
    """Carrega o catálogo a partir dos arquivos de autoria.

    Todo o conhecimento do formato YAML vive em ``app.authoring``; aqui resta apenas a
    validação que depende de montar o grafo de verdade.
    """

    def __init__(self, config_dir: str | Path, *, partition_id: str = "default") -> None:
        self.root = Path(config_dir)
        self.partition_id = partition_id

    def load(self) -> Catalog:
        compilado = compilar_catalogo(self.root, partition_id=self.partition_id)
        catalog = Catalog(
            llms=compilado.llms,
            agents=compilado.agents,
            nodes=compilado.nodes,
            pipelines=compilado.pipelines,
        )
        self._validate_pipelines(catalog)
        return catalog

    @staticmethod
    def _validate_pipelines(catalog: Catalog) -> None:
        for definition in catalog.pipelines.values():
            # Montar a pipeline aqui roda a mesma validação de alcançabilidade, ciclo e
            # junção que o worker roda, então um grafo inválido impede a API de subir em
            # vez de falhar na primeira execução.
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
        if node.node_kind is NodeKind.VERIFICACAO:
            runtime_nodes.append(
                criar_verificacao(
                    name=node.name,
                    node_id=node.node_id,
                    version=node.version,
                    partition_id=node.partition_id,
                    expressao=node.expression or "",
                    escreve=node.writes or "",
                    max_visits=node.max_visits,
                    on_visits_exceeded=node.on_visits_exceeded,
                )
            )
            continue
        if node.node_kind is NodeKind.FINAL:
            runtime_nodes.append(
                criar_final(
                    name=node.name,
                    node_id=node.node_id,
                    version=node.version,
                    partition_id=node.partition_id,
                    desfecho=node.outcome or "concluido",
                    mensagem=node.outcome_message,
                )
            )
            continue
        agent = catalog.agents[(node.agent_id, node.agent_version)]
        llm_config = catalog.llms[(node.llm_config_id, node.llm_config_version)]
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
                reads=node.reads,
                writes=node.writes,
                max_visits=node.max_visits,
                on_visits_exceeded=node.on_visits_exceeded,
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
            state_channels=definition.state_channels,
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
