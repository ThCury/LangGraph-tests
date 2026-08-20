from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from ..consistency import statement
from .base import Repository


class ProjectionRepository(Repository):
    """Idempotent absolute-value projections; never uses Cassandra counters."""

    async def upsert_pipeline_listing(
        self,
        partition_id: str,
        pipeline_id: str,
        name: str,
        published_version: int,
        kind: str,
        checksum: str,
        updated_at: datetime,
        previous_updated_at: datetime | None = None,
    ) -> None:
        if previous_updated_at is not None and previous_updated_at != updated_at:
            await self.session.execute(
                statement(
                    f"DELETE FROM {self.table('pipelines_by_partition')} "
                    "WHERE partition_id=%s AND updated_at=%s AND pipeline_id=%s",
                    quorum=True,
                ),
                (partition_id, previous_updated_at, pipeline_id),
            )
        await self.session.execute(
            statement(
                f"INSERT INTO {self.table('pipelines_by_partition')} "
                "(partition_id,updated_at,pipeline_id,name,published_version,kind,checksum) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                quorum=True,
            ),
            (
                partition_id, updated_at, pipeline_id, name, published_version, kind, checksum,
            ),
        )

    async def replace_node_usage(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        node_id: str,
        *,
        visits: int,
        attempts: int,
        input_tokens: int,
        output_tokens: int,
        total_tokens: int,
        duration_ms: int,
        last_execution_seq: int,
        updated_at: datetime,
    ) -> None:
        await self.session.execute(
            statement(
                f"INSERT INTO {self.table('node_usage_by_run')} "
                "(partition_id,pipeline_run_id,node_id,visits,attempts,input_tokens,output_tokens,"
                "total_tokens,duration_ms,last_execution_seq,updated_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                quorum=True,
            ),
            (
                partition_id, pipeline_run_id, node_id, visits, attempts, input_tokens,
                output_tokens, total_tokens, duration_ms, last_execution_seq, updated_at,
            ),
        )

    async def advance_offset(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        previous_sequence: int,
        new_sequence: int,
        updated_at: datetime,
    ) -> bool:
        from ..lwt import was_applied

        query = statement(
            f"UPDATE {self.table('run_projection_offset_by_id')} "
            "SET last_projected_seq=%s,updated_at=%s WHERE partition_id=%s AND pipeline_run_id=%s "
            "IF last_projected_seq=%s",
            quorum=True,
            serial=True,
        )
        result = await self.session.execute(
            query,
            (new_sequence, updated_at, partition_id, pipeline_run_id, previous_sequence),
        )
        return was_applied(result)

    async def initialize_offset(self, partition_id: str, pipeline_run_id: Any) -> bool:
        from ..lwt import was_applied

        result = await self.session.execute(
            statement(
                f"INSERT INTO {self.table('run_projection_offset_by_id')} "
                "(partition_id,pipeline_run_id,last_projected_seq,updated_at) VALUES (%s,%s,0,%s) "
                "IF NOT EXISTS",
                quorum=True,
                serial=True,
            ),
            (partition_id, pipeline_run_id, datetime.now(UTC)),
        )
        return was_applied(result)
