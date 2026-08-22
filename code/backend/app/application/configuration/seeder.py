"""Import immutable YAML seed definitions into Cassandra at startup."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any

from app.application.configuration.catalog import Catalog
from app.domain import AgentVersion, LLMConfigVersion, NodeVersion, PipelineVersion
from app.infrastructure.cassandra.models import VersionedDefinition
from app.infrastructure.cassandra.repositories import (
    DefinitionRepository,
    ProjectionRepository,
)
from app.infrastructure.cassandra.repositories.base import row_value


@dataclass(frozen=True)
class SeedRecord:
    kind: str
    definition: VersionedDefinition


class CatalogSeeder:
    """Make version conflicts fail fast instead of silently mutating history."""

    def __init__(self, session: Any, keyspace: str) -> None:
        self.definitions = DefinitionRepository(session, keyspace)
        self.projections = ProjectionRepository(session, keyspace)

    async def seed(self, catalog: Catalog) -> None:
        records = catalog_seed_records(catalog)
        for record in records:
            inserted = await self.definitions.insert(record.kind, record.definition)
            if inserted:
                continue
            existing = await self.definitions.get_version(
                record.kind,
                record.definition.partition_id,
                record.definition.definition_id,
                record.definition.version,
            )
            existing_checksum = row_value(existing, "checksum")
            if existing_checksum != record.definition.checksum:
                key = (
                    f"{record.definition.definition_id}@{record.definition.version}"
                )
                raise RuntimeError(
                    f"A versão imutável {record.kind} {key} já existe com outro checksum"
                )

        pipelines: dict[str, list[SeedRecord]] = defaultdict(list)
        for record in records:
            if record.kind == "pipeline":
                pipelines[record.definition.definition_id].append(record)
        for _pipeline_id, versions in pipelines.items():
            latest = max(versions, key=lambda item: item.definition.version).definition
            await self._publish(latest)

    async def _publish(self, definition: VersionedDefinition) -> None:
        current = await self.definitions.get_published_pipeline(
            definition.partition_id, definition.definition_id
        )
        previous_updated_at: datetime | None = None
        should_publish = True
        if current is None:
            expected_version = None
        else:
            current_version = int(row_value(current, "version"))
            current_checksum = str(row_value(current, "checksum"))
            previous_updated_at = row_value(current, "published_at")
            if current_version == definition.version:
                if current_checksum != definition.checksum:
                    raise RuntimeError(
                        "A versão publicada de "
                        f"{definition.definition_id}@{definition.version} tem outro checksum"
                    )
                should_publish = False
                expected_version = current_version
            if current_version > definition.version:
                raise RuntimeError(
                    f"O Cassandra publicou {definition.definition_id}@{current_version}, "
                    f"mas o seed mais recente é @{definition.version}"
                )
            if should_publish:
                expected_version = current_version

        published_at = definition.created_at
        if should_publish:
            applied = await self.definitions.publish_pipeline(
                definition.partition_id,
                definition.definition_id,
                definition.version,
                definition.checksum,
                definition.created_by,
                published_at,
                expected_version,
            )
            if not applied:
                refreshed = await self.definitions.get_published_pipeline(
                    definition.partition_id, definition.definition_id
                )
                if (
                    int(row_value(refreshed, "version", -1)) != definition.version
                    or row_value(refreshed, "checksum") != definition.checksum
                ):
                    raise RuntimeError(
                        f"Conflito ao publicar {definition.definition_id}@{definition.version}"
                    )
        payload = definition.payload
        await self.projections.upsert_pipeline_listing(
            definition.partition_id,
            definition.definition_id,
            definition.name,
            definition.version,
            str(payload["kind"]),
            definition.checksum,
            published_at,
            previous_updated_at,
        )


def catalog_seed_records(catalog: Catalog) -> list[SeedRecord]:
    records: list[SeedRecord] = []
    for definition in sorted(catalog.llms.values(), key=_sort_key):
        payload = {
            "provider": definition.provider.value,
            "model": definition.model,
            "endpoint": definition.endpoint,
            "credential_ref": definition.credential_ref,
            "parameters": {
                **definition.parameters,
                "temperature": definition.temperature,
                "max_tokens": definition.max_tokens,
                "timeout_seconds": definition.timeout_seconds,
            },
        }
        records.append(_seed_record("llm_config", definition, payload))
    for definition in sorted(catalog.agents.values(), key=_sort_key):
        payload = {
            "description": definition.description,
            "system_prompt": definition.system_prompt,
            "extra_prompts": definition.extra_prompts,
            "response_schema": definition.response_schema,
            "retry_policy": _politica_canonica(definition.retry_policy),
        }
        records.append(_seed_record("agent", definition, payload))
    for definition in sorted(catalog.nodes.values(), key=_sort_key):
        payload = {
            "agent_id": definition.agent_id,
            "agent_version": definition.agent_version,
            "llm_config_id": definition.llm_config_id,
            "llm_config_version": definition.llm_config_version,
            "context_policy": {
                "input_policy": definition.input_policy.value,
                "context_prompt": definition.context_prompt,
                "constant_trigger": definition.constant_trigger,
            },
            "timeout_seconds": definition.timeout_seconds,
        }
        records.append(_seed_record("node", definition, payload))
    for definition in sorted(catalog.pipelines.values(), key=_sort_key):
        snapshot = catalog.pipeline_snapshot(definition.pipeline_id, definition.version)
        payload = {
            "kind": definition.kind.value,
            "graph": {
                "nodes": [
                    f"{node.node_id}@{node.version}" for node in definition.nodes
                ],
                "edges": [edge.model_dump(mode="json") for edge in definition.edges],
                "entry_nodes": definition.entry_nodes,
                "finish_nodes": definition.finish_nodes,
                "join_policies": {
                    target: policy.value
                    for target, policy in definition.join_policies.items()
                },
            },
            "limits": definition.limits.model_dump(mode="json"),
            "snapshot": snapshot,
            "published_at": definition.created_at,
        }
        records.append(_seed_record("pipeline", definition, payload))
    return records


def _seed_record(
    kind: str,
    definition: LLMConfigVersion | AgentVersion | NodeVersion | PipelineVersion,
    payload: dict[str, Any],
) -> SeedRecord:
    definition_id = _definition_id(definition)
    # The checksum covers every immutable field, not only the storage payload.
    # This prevents a renamed definition from silently reusing the same version.
    checksum_payload = {
        "kind": kind,
        "definition_id": definition_id,
        "version": definition.version,
        "name": definition.name,
        "created_by": definition.created_by or "yaml-seed",
        "created_at": definition.created_at,
        "payload": payload,
    }
    checksum = hashlib.sha256(_canonical_json(checksum_payload).encode("utf-8")).hexdigest()
    return SeedRecord(
        kind=kind,
        definition=VersionedDefinition(
            partition_id=definition.partition_id,
            definition_id=definition_id,
            version=definition.version,
            name=definition.name,
            payload=payload,
            checksum=checksum,
            created_by=definition.created_by or "yaml-seed",
            created_at=definition.created_at,
        ),
    )


def _canonical_json(value: Any) -> str:
    def default(item: Any) -> Any:
        if isinstance(item, datetime):
            return item.isoformat()
        if isinstance(item, Enum):
            return item.value
        if isinstance(item, (set, frozenset)):
            # Conjunto não tem ordem, e a de iteração muda entre processos. Ordenar aqui
            # é a última linha de defesa do determinismo do checksum.
            return sorted(str(elemento) for elemento in item)
        raise TypeError(f"Tipo não serializável no checksum: {type(item).__name__}")

    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=default,
    )


def _politica_canonica(policy: Any) -> dict[str, Any]:
    """Serializa a política de tentativas com ordem estável.

    ``RetryPolicy.retry_on`` é um ``set``, e a ordem de iteração de um conjunto de
    strings muda entre processos por causa da randomização de hash do Python. Como o
    valor entra no checksum da definição, isso fazia a API e o worker calcularem
    checksums diferentes para o MESMO arquivo — e o arranque falhava com "já existe com
    outro checksum", de forma intermitente e sem relação com qualquer edição.
    """
    dados = policy.model_dump(mode="json")
    valor = dados.get("retry_on")
    if isinstance(valor, (list, set, frozenset)):
        dados["retry_on"] = sorted(str(item) for item in valor)
    return dados


def _definition_id(value: Any) -> str:
    """Identificador de uma definição, decidido pelo tipo.

    Escolher por presença de atributo estava errado: ``NodeVersion`` também tem
    ``llm_config_id``, então um node era identificado pela LLM que ele usa. O sintoma só
    apareceu quando estados sem LLM passaram a existir e o identificador virou ``None``.
    """
    if isinstance(value, NodeVersion):
        return value.node_id
    if isinstance(value, AgentVersion):
        return value.agent_id
    if isinstance(value, LLMConfigVersion):
        return value.llm_config_id
    if isinstance(value, PipelineVersion):
        return value.pipeline_id
    raise TypeError(type(value).__name__)


def _sort_key(value: Any) -> tuple[str, int]:
    return _definition_id(value), int(value.version)
