from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

from ..buckets import day_bucket, month_bucket
from ..codec import json_dumps
from ..lwt import was_applied
from ..models import PipelineRun
from .base import Repository, rows


class PipelineRunRepository(Repository):
    async def create(self, run: PipelineRun) -> bool:
        columns = (
            "partition_id,pipeline_run_id,pipeline_id,pipeline_version,run_number,requested_by,"
            "input_json,input_hash,snapshot_json,status,current_nodes,created_at,started_at,"
            "finished_at,duration_ms,input_tokens,output_tokens,total_tokens,token_source,estimated_cost,"
            "currency,"
            "cancellation_requested_at,error_json,last_event_seq,last_execution_seq,"
            "last_projected_seq,fence_token"
        )
        values = (
            run.partition_id, run.pipeline_run_id, run.pipeline_id, run.pipeline_version,
            run.run_number, run.requested_by, json_dumps(run.input_payload), run.input_hash,
            json_dumps(run.snapshot), run.status, set(run.current_nodes), run.created_at,
            run.started_at, run.finished_at, run.duration_ms, run.input_tokens, run.output_tokens,
            run.total_tokens, run.token_source,
            Decimal(run.estimated_cost) if run.estimated_cost else None,
            run.currency, run.cancellation_requested_at,
            json_dumps(run.error_json) if run.error_json is not None else None,
            run.last_event_seq, run.last_execution_seq, run.last_projected_seq, run.fence_token,
        )
        placeholders = ",".join(["%s"] * len(values))
        result = await self.session.execute(
            f"INSERT INTO {self.table('pipeline_run_by_id')} ({columns}) "
            f"VALUES ({placeholders}) IF NOT EXISTS",
            values,
        )
        return was_applied(result)

    async def get(self, partition_id: str, pipeline_run_id: Any) -> Any | None:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('pipeline_run_by_id')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s",
            (partition_id, pipeline_run_id),
        )
        return result.one() if hasattr(result, "one") else next(iter(result or ()), None)

    async def transition_status(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        from_status: str,
        to_status: str,
        *,
        current_nodes: set[str] | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        duration_ms: int | None = None,
        error: dict[str, Any] | None = None,
    ) -> bool:
        result = await self.session.execute(
            f"UPDATE {self.table('pipeline_run_by_id')} SET status=%s,current_nodes=%s,"
            "started_at=%s,finished_at=%s,duration_ms=%s,error_json=%s "
            "WHERE partition_id=%s AND pipeline_run_id=%s IF status=%s",
            (
                to_status, current_nodes or set(), started_at, finished_at, duration_ms,
                json_dumps(error) if error is not None else None, partition_id, pipeline_run_id,
                from_status,
            ),
        )
        return was_applied(result)

    async def request_cancel(
        self, partition_id: str, pipeline_run_id: Any, requested_at: datetime, requested_by: str
    ) -> bool:
        for expected_status in ("queued", "running"):
            result = await self.session.execute(
                f"UPDATE {self.table('pipeline_run_by_id')} SET status='cancelling',"
                "cancellation_requested_at=%s,cancelled_by=%s "
                "WHERE partition_id=%s AND pipeline_run_id=%s IF status=%s",
                (
                    requested_at, requested_by, partition_id, pipeline_run_id,
                    expected_status,
                ),
            )
            if was_applied(result):
                return True
        return False

    async def update_totals(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        *,
        input_tokens: int,
        output_tokens: int,
        total_tokens: int,
        token_source: str,
        estimated_cost: str | None,
        currency: str | None,
        last_projected_seq: int,
        expected_projected_seq: int,
    ) -> bool:
        """Idempotently project absolute totals, guarded by the prior event offset."""
        result = await self.session.execute(
            f"UPDATE {self.table('pipeline_run_by_id')} SET input_tokens=%s,output_tokens=%s,"
            "total_tokens=%s,token_source=%s,estimated_cost=%s,currency=%s,last_projected_seq=%s "
            "WHERE partition_id=%s AND pipeline_run_id=%s IF last_projected_seq=%s",
            (
                input_tokens, output_tokens, total_tokens, token_source,
                Decimal(estimated_cost) if estimated_cost is not None else None, currency,
                last_projected_seq, partition_id, pipeline_run_id, expected_projected_seq,
            ),
        )
        return was_applied(result)

    async def advance_execution_sequence(
        self,
        partition_id: str,
        pipeline_run_id: Any,
        previous_sequence: int,
        new_sequence: int,
    ) -> bool:
        """Advance the node-attempt bucket high-water mark with a replay-safe CAS."""
        if new_sequence <= previous_sequence:
            raise ValueError("new_sequence must be greater than previous_sequence")
        result = await self.session.execute(
            f"UPDATE {self.table('pipeline_run_by_id')} SET last_execution_seq=%s "
            "WHERE partition_id=%s AND pipeline_run_id=%s IF last_execution_seq=%s",
            (new_sequence, partition_id, pipeline_run_id, previous_sequence),
        )
        return was_applied(result)

    async def project_run(
        self,
        run: PipelineRun,
        dimension_values: list[tuple[str, str]] | None = None,
        previous_status_projection: tuple[str, datetime] | None = None,
    ) -> None:
        """Write denormalized list projections with absolute values (safe to replay)."""
        started = run.started_at or run.created_at
        base = (
            run.partition_id, run.pipeline_id, month_bucket(started), started, run.pipeline_run_id,
            run.pipeline_version, run.run_number, run.status, run.requested_by, run.finished_at,
            run.duration_ms, run.total_tokens,
        )
        await self.session.execute(
            f"INSERT INTO {self.table('pipeline_runs_by_pipeline_bucket')} "
            "(partition_id,pipeline_id,month_bucket,started_at,pipeline_run_id,pipeline_version,"
            "run_number,status,requested_by,finished_at,duration_ms,total_tokens) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            base,
        )
        await self.session.execute(
            f"INSERT INTO {self.table('pipeline_runs_by_partition_bucket')} "
            "(partition_id,month_bucket,started_at,pipeline_run_id,pipeline_id," 
            "pipeline_version,run_number,status,requested_by,finished_at,duration_ms,total_tokens) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (
                run.partition_id, month_bucket(started), started, run.pipeline_run_id,
                run.pipeline_id, run.pipeline_version, run.run_number, run.status,
                run.requested_by, run.finished_at, run.duration_ms, run.total_tokens,
            ),
        )
        if previous_status_projection is not None:
            previous_status, previous_started_at = previous_status_projection
            if previous_started_at != started:
                await self.session.execute(
                    f"DELETE FROM {self.table('pipeline_runs_by_pipeline_bucket')} "
                    "WHERE partition_id=%s AND pipeline_id=%s AND month_bucket=%s "
                    "AND started_at=%s AND pipeline_run_id=%s",
                    (
                        run.partition_id, run.pipeline_id, month_bucket(previous_started_at),
                        previous_started_at, run.pipeline_run_id,
                    ),
                )
                await self.session.execute(
                    f"DELETE FROM {self.table('pipeline_runs_by_partition_bucket')} "
                    "WHERE partition_id=%s AND month_bucket=%s "
                    "AND started_at=%s AND pipeline_run_id=%s",
                    (
                        run.partition_id, month_bucket(previous_started_at),
                        previous_started_at, run.pipeline_run_id,
                    ),
                )
            if previous_status != run.status or previous_started_at != started:
                await self.session.execute(
                    f"DELETE FROM {self.table('pipeline_runs_by_status_bucket')} "
                    "WHERE partition_id=%s AND status=%s AND day_bucket=%s "
                    "AND started_at=%s AND pipeline_run_id=%s",
                    (
                        run.partition_id, previous_status, day_bucket(previous_started_at),
                        previous_started_at, run.pipeline_run_id,
                    ),
                )
        await self.session.execute(
            f"INSERT INTO {self.table('pipeline_runs_by_status_bucket')} "
            "(partition_id,status,day_bucket,started_at,pipeline_run_id,pipeline_id,"
            "pipeline_version,"
            "run_number,finished_at,duration_ms,total_tokens) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (
                run.partition_id, run.status, day_bucket(started), started, run.pipeline_run_id,
                run.pipeline_id, run.pipeline_version, run.run_number, run.finished_at,
                run.duration_ms, run.total_tokens,
            ),
        )
        for dimension_type, dimension_value in dimension_values or ():
            await self.session.execute(
                f"INSERT INTO {self.table('pipeline_runs_by_dimension_bucket')} "
                "(partition_id,dimension_type,dimension_value,month_bucket,started_at,"
                "pipeline_run_id,"
                "pipeline_id,status,total_tokens) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    run.partition_id, dimension_type, dimension_value, month_bucket(started),
                    started, run.pipeline_run_id, run.pipeline_id, run.status,
                    run.total_tokens,
                ),
            )

    async def list_by_pipeline(
        self, partition_id: str, pipeline_id: str, bucket: str, limit: int = 100
    ) -> list[Any]:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('pipeline_runs_by_pipeline_bucket')} "
            "WHERE partition_id=%s AND pipeline_id=%s AND month_bucket=%s LIMIT %s",
            (partition_id, pipeline_id, bucket, limit),
        )
        return rows(result)

    async def list_by_partition(
        self, partition_id: str, bucket: str, limit: int = 100
    ) -> list[Any]:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('pipeline_runs_by_partition_bucket')} "
            "WHERE partition_id=%s AND month_bucket=%s LIMIT %s",
            (partition_id, bucket, limit),
        )
        return rows(result)
