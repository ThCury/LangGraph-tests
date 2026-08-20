from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from ..buckets import sequence_bucket
from ..codec import json_dumps
from ..lwt import was_applied
from ..models import RunEvent
from .base import Repository, row_value, rows


class EventRepository(Repository):
    def __init__(self, session: Any, keyspace: str, *, bucket_size: int = 1_000) -> None:
        super().__init__(session, keyspace)
        if bucket_size < 1:
            raise ValueError("bucket_size must be positive")
        self.bucket_size = bucket_size

    async def set_fence(
        self, partition_id: str, pipeline_run_id: Any, fence_token: int
    ) -> bool:
        result = await self.session.execute(
            f"UPDATE {self.table('run_event_sequence_by_id')} SET fence_token=%s,updated_at=%s "
            "WHERE partition_id=%s AND pipeline_run_id=%s IF fence_token < %s",
            (fence_token, datetime.now(UTC), partition_id, pipeline_run_id, fence_token),
        )
        if was_applied(result):
            return True
        insert = await self.session.execute(
            f"INSERT INTO {self.table('run_event_sequence_by_id')} "
            "(partition_id,pipeline_run_id,last_event_seq,fence_token,updated_at) "
            "VALUES (%s,%s,0,%s,%s) IF NOT EXISTS",
            (partition_id, pipeline_run_id, fence_token, datetime.now(UTC)),
        )
        if was_applied(insert):
            return True
        current = await self.session.execute(
            f"SELECT fence_token FROM {self.table('run_event_sequence_by_id')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s",
            (partition_id, pipeline_run_id),
        )
        row = current.one() if hasattr(current, "one") else next(iter(current or ()), None)
        return int(row_value(row, "fence_token", -1)) == fence_token

    async def next_sequence(
        self, partition_id: str, pipeline_run_id: Any, fence_token: int, max_retries: int = 20
    ) -> int:
        for _ in range(max_retries):
            result = await self.session.execute(
                f"SELECT last_event_seq,fence_token FROM "
                f"{self.table('run_event_sequence_by_id')} "
                "WHERE partition_id=%s AND pipeline_run_id=%s",
                (partition_id, pipeline_run_id),
            )
            row = result.one() if hasattr(result, "one") else next(iter(result or ()), None)
            if row is None:
                raise RuntimeError("Event sequence is not initialized for this run")
            if int(row_value(row, "fence_token")) != fence_token:
                raise RuntimeError("Worker fence token is stale")
            previous = int(row_value(row, "last_event_seq", 0))
            candidate = previous + 1
            update = await self.session.execute(
                f"UPDATE {self.table('run_event_sequence_by_id')} "
                "SET last_event_seq=%s,updated_at=%s "
                "WHERE partition_id=%s AND pipeline_run_id=%s "
                "IF last_event_seq=%s AND fence_token=%s",
                (
                    candidate, datetime.now(UTC), partition_id, pipeline_run_id, previous,
                    fence_token,
                ),
            )
            if was_applied(update):
                return candidate
        raise RuntimeError("Could not allocate event sequence after concurrent updates")

    async def append(self, event: RunEvent, *, ttl_seconds: int = 0) -> None:
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds cannot be negative")
        ttl = " USING TTL %s" if ttl_seconds else ""
        values = (
            event.partition_id, event.pipeline_run_id,
            sequence_bucket(event.event_seq, self.bucket_size),
            event.event_seq, event.event_id, event.event_type, event.occurred_at,
            event.node_execution_id, json_dumps(event.payload), event.fence_token,
        )
        await self.session.execute(
            f"INSERT INTO {self.table('events_by_run_bucket')} "
            "(partition_id,pipeline_run_id,bucket_no,event_seq,event_id,event_type,occurred_at,"
            "node_execution_id,payload_json,fence_token) "
            f"VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s){ttl}",
            values + ((ttl_seconds,) if ttl_seconds else ()),
        )

    async def list_after(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        bucket_no: int,
        after_sequence: int,
        limit: int = 500,
    ) -> list[Any]:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('events_by_run_bucket')} WHERE partition_id=%s "
            "AND pipeline_run_id=%s AND bucket_no=%s AND event_seq>%s LIMIT %s",
            (partition_id, pipeline_run_id, bucket_no, after_sequence, limit),
        )
        return rows(result)

    async def list_until(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        *,
        after_sequence: int,
        last_sequence: int,
    ) -> list[Any]:
        """Replay persisted events after an SSE cursor across bounded partitions."""
        if last_sequence <= after_sequence:
            return []
        first_bucket = sequence_bucket(after_sequence + 1, self.bucket_size)
        last_bucket = sequence_bucket(last_sequence, self.bucket_size)
        collected: list[Any] = []
        for bucket_no in range(first_bucket, last_bucket + 1):
            collected.extend(
                await self.list_after(
                    partition_id, pipeline_run_id, bucket_no, after_sequence, limit=500
                )
            )
        return collected

    def cursor(self, event: RunEvent) -> str:
        bucket = sequence_bucket(event.event_seq, self.bucket_size)
        return f"{bucket}:{event.event_seq}:{event.event_id}"
