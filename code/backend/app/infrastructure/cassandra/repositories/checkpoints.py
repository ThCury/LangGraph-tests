from __future__ import annotations

from typing import Any

from ..codec import json_dumps
from ..models import GraphCheckpoint
from .base import Repository


class CheckpointRepository(Repository):
    async def save(
        self, checkpoint: GraphCheckpoint, *, fence_token: int, ttl_seconds: int = 0
    ) -> None:
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds cannot be negative")
        ttl = " USING TTL %s" if ttl_seconds else ""
        values = (
            checkpoint.partition_id, checkpoint.pipeline_run_id, checkpoint.checkpoint_seq,
            checkpoint.state_version, json_dumps(checkpoint.state), set(checkpoint.next_nodes),
            checkpoint.created_at, fence_token,
        )
        await self.session.execute(
            f"INSERT INTO {self.table('graph_checkpoints_by_run')} "
            "(partition_id,pipeline_run_id,checkpoint_seq,state_version,state_json,next_nodes,"
            "created_at,fence_token) "
            f"VALUES (%s,%s,%s,%s,%s,%s,%s,%s) IF NOT EXISTS{ttl}",
            values + ((ttl_seconds,) if ttl_seconds else ()),
        )

    async def latest(self, partition_id: str, pipeline_run_id: Any) -> Any | None:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('graph_checkpoints_by_run')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s LIMIT 1",
            (partition_id, pipeline_run_id),
        )
        return result.one() if hasattr(result, "one") else next(iter(result or ()), None)
