from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from ..codec import json_dumps
from ..lwt import was_applied
from ..models import VersionedDefinition
from .base import Repository, rows

DefinitionKind = Literal["llm_config", "agent", "node", "pipeline"]


class DefinitionRepository(Repository):
    """Immutable configuration versions plus the published pipeline pointer."""

    async def insert(self, kind: DefinitionKind, definition: VersionedDefinition) -> bool:
        table, _ = self._target(kind)
        payload = definition.payload
        common = (
            definition.partition_id,
            definition.definition_id,
            definition.version,
            definition.name,
        )
        if kind == "llm_config":
            columns = (
                "partition_id,llm_config_id,version,name,provider,model,endpoint,"
                "credential_ref,parameters_json,checksum,created_by,created_at"
            )
            values = common + (
                payload["provider"], payload["model"], payload.get("endpoint"),
                payload.get("credential_ref"), json_dumps(payload.get("parameters", {})),
                definition.checksum, definition.created_by, definition.created_at,
            )
        elif kind == "agent":
            columns = (
                "partition_id,agent_id,version,name,description,system_prompt,extra_prompts,"
                "response_schema_json,retry_policy_json,checksum,created_by,created_at"
            )
            values = common + (
                payload.get("description"), payload["system_prompt"],
                list(payload.get("extra_prompts", [])),
                json_dumps(payload["response_schema"]),
                json_dumps(payload.get("retry_policy", {})), definition.checksum,
                definition.created_by, definition.created_at,
            )
        elif kind == "node":
            columns = (
                "partition_id,node_id,version,name,agent_id,agent_version,llm_config_id,"
                "llm_config_version,context_policy_json,timeout_seconds,checksum,created_by,"
                "created_at"
            )
            values = common + (
                payload["agent_id"], payload["agent_version"], payload["llm_config_id"],
                payload["llm_config_version"], json_dumps(payload.get("context_policy", {})),
                payload.get("timeout_seconds"), definition.checksum, definition.created_by,
                definition.created_at,
            )
        else:
            columns = (
                "partition_id,pipeline_id,version,name,kind,graph_json,limits_json,snapshot_json,"
                "checksum,created_by,created_at,published_at"
            )
            values = common + (
                payload["kind"], json_dumps(payload["graph"]),
                json_dumps(payload.get("limits", {})),
                json_dumps(payload["snapshot"]), definition.checksum, definition.created_by,
                definition.created_at, payload.get("published_at"),
            )
        placeholders = ",".join(["%s"] * len(values))
        result = await self.session.execute(
            f"INSERT INTO {self.table(table)} ({columns}) VALUES ({placeholders}) IF NOT EXISTS",
            values,
        )
        return was_applied(result)

    async def list_versions(
        self, kind: DefinitionKind, partition_id: str, definition_id: str, limit: int = 100
    ) -> list[Any]:
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        table, id_column = self._target(kind)
        result = await self.session.execute(
            f"SELECT * FROM {self.table(table)} WHERE partition_id=%s "
            f"AND {id_column}=%s LIMIT %s",
            (partition_id, definition_id, limit),
        )
        return rows(result)

    async def get_version(
        self, kind: DefinitionKind, partition_id: str, definition_id: str, version: int
    ) -> Any | None:
        table, id_column = self._target(kind)
        result = await self.session.execute(
            f"SELECT * FROM {self.table(table)} WHERE partition_id=%s "
            f"AND {id_column}=%s AND version=%s",
            (partition_id, definition_id, version),
        )
        return result.one() if hasattr(result, "one") else next(iter(result or ()), None)

    async def publish_pipeline(
        self,
        partition_id: str,
        pipeline_id: str,
        version: int,
        checksum: str,
        published_by: str,
        published_at: datetime,
        expected_version: int | None,
    ) -> bool:
        table = self.table("published_version_by_pipeline")
        values = (version, checksum, published_by, published_at, partition_id, pipeline_id)
        if expected_version is None:
            result = await self.session.execute(
                f"INSERT INTO {table} "
                "(partition_id,pipeline_id,version,checksum,published_by,published_at) "
                "VALUES (%s,%s,%s,%s,%s,%s) IF NOT EXISTS",
                (partition_id, pipeline_id, version, checksum, published_by, published_at),
            )
        else:
            result = await self.session.execute(
                f"UPDATE {table} SET version=%s,checksum=%s,published_by=%s,published_at=%s "
                "WHERE partition_id=%s AND pipeline_id=%s IF version=%s",
                values + (expected_version,),
            )
        return was_applied(result)

    async def get_published_pipeline(
        self, partition_id: str, pipeline_id: str
    ) -> Any | None:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('published_version_by_pipeline')} "
            "WHERE partition_id=%s AND pipeline_id=%s",
            (partition_id, pipeline_id),
        )
        return result.one() if hasattr(result, "one") else next(iter(result or ()), None)

    @staticmethod
    def _target(kind: DefinitionKind) -> tuple[str, str]:
        targets = {
            "llm_config": ("llm_config_versions_by_id", "llm_config_id"),
            "agent": ("agent_versions_by_id", "agent_id"),
            "node": ("node_versions_by_id", "node_id"),
            "pipeline": ("pipeline_versions_by_id", "pipeline_id"),
        }
        try:
            return targets[kind]
        except KeyError as exc:
            raise ValueError(f"Unsupported definition kind: {kind}") from exc
