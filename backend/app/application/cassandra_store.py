"""Implementacao da porta de execucao sobre os repositorios Cassandra."""

from __future__ import annotations

from calendar import monthrange
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from app.application.errors import ConflictError, StaleWorkerError
from app.application.models import (
    AttemptRecord,
    EventRecord,
    LeaseRecord,
    RunFilters,
    RunRecord,
)
from app.domain import PipelineStatus, TokenUsage, UsageSource
from app.infrastructure.cassandra.codec import json_loads
from app.infrastructure.cassandra.lwt import was_applied
from app.infrastructure.cassandra.models import (
    GraphCheckpoint,
    NodeAttempt,
    RunEvent,
)
from app.infrastructure.cassandra.models import (
    PipelineRun as CassandraPipelineRun,
)
from app.infrastructure.cassandra.repositories import (
    CheckpointRepository,
    EventRepository,
    IdempotencyRepository,
    LeaseRepository,
    NodeAttemptRepository,
    PipelineRunRepository,
    SequenceRepository,
)
from app.infrastructure.cassandra.repositories.base import as_utc, row_value


class CassandraRunStore:
    def __init__(
        self,
        session: Any,
        keyspace: str,
        *,
        event_bucket_size: int = 1_000,
        attempt_bucket_size: int = 250,
        event_ttl_seconds: int = 0,
        attempt_ttl_seconds: int = 0,
        checkpoint_ttl_seconds: int = 0,
        idempotency_ttl_seconds: int = 86_400,
    ) -> None:
        self.session = session
        self.keyspace = keyspace
        self.runs = PipelineRunRepository(session, keyspace)
        self.attempts = NodeAttemptRepository(
            session, keyspace, bucket_size=attempt_bucket_size
        )
        self.events = EventRepository(session, keyspace, bucket_size=event_bucket_size)
        self.checkpoints = CheckpointRepository(session, keyspace)
        self.idempotency = IdempotencyRepository(session, keyspace)
        self.sequences = SequenceRepository(session, keyspace)
        self.leases = LeaseRepository(session, keyspace)
        self.event_ttl_seconds = event_ttl_seconds
        self.attempt_ttl_seconds = attempt_ttl_seconds
        self.checkpoint_ttl_seconds = checkpoint_ttl_seconds
        self.idempotency_ttl_seconds = idempotency_ttl_seconds

    async def reserve_idempotency(
        self,
        partition_id: str,
        key: str,
        request_hash: str,
        pipeline_run_id: UUID,
    ) -> tuple[bool, UUID]:
        try:
            result = await self.idempotency.reserve(
                partition_id,
                key,
                request_hash,
                pipeline_run_id,
                ttl_seconds=self.idempotency_ttl_seconds,
            )
        except ValueError as exc:
            raise ConflictError(str(exc)) from exc
        return result.created, result.pipeline_run_id

    async def next_run_number(self, partition_id: str, pipeline_id: str) -> int:
        return await self.sequences.next_run_number(partition_id, pipeline_id)

    async def create_run(self, run: RunRecord) -> bool:
        created = await self.runs.create(_to_cassandra_run(run))
        if created:
            await self.runs.project_run(_to_cassandra_run(run))
        return created

    async def get_run(self, partition_id: str, pipeline_run_id: UUID) -> RunRecord | None:
        row = await self.runs.get(partition_id, pipeline_run_id)
        return _run_from_row(row) if row is not None else None

    async def list_runs(
        self,
        partition_id: str,
        filters: RunFilters,
        *,
        limit: int = 500,
    ) -> list[RunRecord]:
        candidates: dict[UUID, Any] = {}
        upper_bound = _aware(filters.started_to) if filters.started_to else None
        if filters.pipeline_id:
            for bucket in _month_buckets(filters.started_from, filters.started_to):
                if upper_bound is None:
                    rows = await self.runs.list_by_pipeline(
                        partition_id, filters.pipeline_id, bucket, limit=limit
                    )
                else:
                    result = await self.runs.session.execute(
                        f"SELECT * FROM {self.runs.table('pipeline_runs_by_pipeline_bucket')} "
                        "WHERE partition_id=%s AND pipeline_id=%s AND month_bucket=%s "
                        "AND started_at <= %s LIMIT %s",
                        (
                            partition_id,
                            filters.pipeline_id,
                            bucket,
                            upper_bound,
                            limit,
                        ),
                    )
                    rows = list(result or ())
                for row in rows:
                    candidates[row_value(row, "pipeline_run_id")] = row
        elif filters.status:
            for bucket in _day_buckets(filters.started_from, filters.started_to):
                query = (
                    f"SELECT * FROM {self.runs.table('pipeline_runs_by_status_bucket')} "
                    "WHERE partition_id=%s AND status=%s AND day_bucket=%s"
                )
                params: tuple[Any, ...] = (
                    partition_id,
                    filters.status.value,
                    bucket,
                )
                if upper_bound is not None:
                    query += " AND started_at <= %s"
                    params += (upper_bound,)
                query += " LIMIT %s"
                result = await self.runs.session.execute(query, params + (limit,))
                for row in list(result or ()):
                    candidates[row_value(row, "pipeline_run_id")] = row
        else:
            for bucket in _month_buckets(filters.started_from, filters.started_to):
                if upper_bound is None:
                    rows = await self.runs.list_by_partition(
                        partition_id, bucket, limit=limit
                    )
                else:
                    result = await self.runs.session.execute(
                        f"SELECT * FROM {self.runs.table('pipeline_runs_by_partition_bucket')} "
                        "WHERE partition_id=%s AND month_bucket=%s "
                        "AND started_at <= %s LIMIT %s",
                        (partition_id, bucket, upper_bound, limit),
                    )
                    rows = list(result or ())
                for row in rows:
                    candidates[row_value(row, "pipeline_run_id")] = row

        hydrated: list[RunRecord] = []
        for run_id in candidates:
            run = await self.get_run(partition_id, run_id)
            if run and _matches_time(run, filters):
                hydrated.append(run)
        if filters.status:
            hydrated = [run for run in hydrated if run.status == filters.status]
        if filters.model or filters.agent:
            matching: list[RunRecord] = []
            for run in hydrated:
                attempts = await self.list_attempts(partition_id, run.pipeline_run_id)
                if any(
                    (not filters.model or item.model == filters.model)
                    and (
                        not filters.agent
                        or item.agent_id == filters.agent
                        or item.agent == filters.agent
                    )
                    for item in attempts
                ):
                    matching.append(run)
            hydrated = matching
        hydrated.sort(key=lambda item: item.started_at or item.created_at, reverse=True)
        return hydrated[:limit]

    async def request_cancel(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        requested_at: datetime,
        requested_by: str,
    ) -> bool:
        previous = await self.get_run(partition_id, pipeline_run_id)
        changed = await self.runs.request_cancel(
            partition_id, pipeline_run_id, requested_at, requested_by
        )
        if changed:
            current = await self.get_run(partition_id, pipeline_run_id)
            if current:
                await self.runs.project_run(
                    _to_cassandra_run(current),
                    previous_status_projection=(
                        previous.status.value if previous else "queued",
                        (previous.started_at or previous.created_at)
                        if previous
                        else requested_at,
                    ),
                )
        return changed

    async def transition_run(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        from_status: str,
        to_status: str,
        *,
        current_nodes: set[str] | None = None,
        started_at: datetime | None = None,
        finished_at: datetime | None = None,
        duration_ms: int | None = None,
        error: dict[str, Any] | None = None,
        fence_token: int | None = None,
    ) -> bool:
        previous = await self.get_run(partition_id, pipeline_run_id)
        if previous is None:
            return False
        effective_nodes = (
            current_nodes if current_nodes is not None else set(previous.current_nodes)
        )
        effective_started = started_at if started_at is not None else previous.started_at
        effective_finished = finished_at if finished_at is not None else previous.finished_at
        effective_duration = duration_ms if duration_ms is not None else previous.duration_ms
        effective_error = error if error is not None else previous.error
        if fence_token is None:
            changed = await self.runs.transition_status(
                partition_id,
                pipeline_run_id,
                from_status,
                to_status,
                current_nodes=effective_nodes,
                started_at=effective_started,
                finished_at=effective_finished,
                duration_ms=effective_duration,
                error=effective_error,
            )
        else:
            result = await self.runs.session.execute(
                f"UPDATE {self.runs.table('pipeline_run_by_id')} SET status=%s,current_nodes=%s,"
                "started_at=%s,finished_at=%s,duration_ms=%s,error_json=%s "
                "WHERE partition_id=%s AND pipeline_run_id=%s "
                "IF status=%s AND fence_token=%s",
                (
                    to_status,
                    effective_nodes,
                    effective_started,
                    effective_finished,
                    effective_duration,
                    _json_or_none(effective_error),
                    partition_id,
                    pipeline_run_id,
                    from_status,
                    fence_token,
                ),
            )
            changed = was_applied(result)
        if changed:
            current = await self.get_run(partition_id, pipeline_run_id)
            if current:
                await self.runs.project_run(
                    _to_cassandra_run(current),
                    previous_status_projection=(
                        previous.status.value,
                        previous.started_at or previous.created_at,
                    ),
                )
        return changed

    async def update_totals(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        *,
        input_tokens: int,
        output_tokens: int,
        total_tokens: int,
        token_source: str = "unavailable",
        last_event_seq: int,
        fence_token: int | None = None,
    ) -> None:
        previous = await self.get_run(partition_id, pipeline_run_id)
        if previous is None:
            return
        if fence_token is not None:
            result = await self.runs.session.execute(
                f"UPDATE {self.runs.table('pipeline_run_by_id')} SET input_tokens=%s,"
                "output_tokens=%s,total_tokens=%s,token_source=%s,last_event_seq=%s,"
                "last_projected_seq=%s "
                "WHERE partition_id=%s AND pipeline_run_id=%s "
                "IF fence_token=%s AND last_event_seq < %s",
                (
                    input_tokens,
                    output_tokens,
                    total_tokens,
                    token_source,
                    last_event_seq,
                    last_event_seq,
                    partition_id,
                    pipeline_run_id,
                    fence_token,
                    last_event_seq,
                ),
            )
            if not was_applied(result):
                current = await self.get_run(partition_id, pipeline_run_id)
                if current is None or current.fence_token != fence_token:
                    raise StaleWorkerError("Worker perdeu o fence token")
                if current.last_event_seq >= last_event_seq:
                    return
                raise StaleWorkerError("Projecao de totais perdeu o CAS monotono")
        else:
            await self.runs.update_totals(
                partition_id,
                pipeline_run_id,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                total_tokens=total_tokens,
                token_source=token_source,
                estimated_cost=None,
                currency=None,
                last_projected_seq=last_event_seq,
                expected_projected_seq=previous.last_event_seq,
            )
        current = await self.get_run(partition_id, pipeline_run_id)
        if current:
            await self.runs.project_run(_to_cassandra_run(current))

    async def save_attempt(
        self, attempt: AttemptRecord, *, fence_token: int | None = None
    ) -> None:
        if fence_token is not None:
            current_fence = await self._current_fence(
                attempt.partition_id, attempt.pipeline_run_id
            )
            if current_fence != fence_token:
                raise StaleWorkerError("Worker perdeu o fence token")
        raw_answer = attempt.answer
        response_json = (
            None
            if raw_answer is None
            else {"__answer_envelope_version__": 1, "value": raw_answer}
        )
        stored_error = dict(attempt.error or {})
        stored_error["orchestration"] = {
            "node_name": attempt.node,
            "agent_name": attempt.agent,
            "retry_reason": attempt.retry_reason,
            "retryable": attempt.retryable,
        }
        attempt_values: dict[str, Any] = dict(
            partition_id=attempt.partition_id,
            pipeline_run_id=attempt.pipeline_run_id,
            node_execution_id=attempt.node_execution_id,
            execution_seq=attempt.execution_seq,
            attempt_no=attempt.attempt,
            visit_no=attempt.visit,
            iteration_no=attempt.iteration,
            node_id=attempt.node_id,
            node_version=attempt.node_version,
            agent_id=attempt.agent_id,
            agent_version=attempt.agent_version,
            llm_config_id=attempt.llm_config_id,
            llm_config_version=attempt.llm_config_version,
            provider=attempt.provider,
            model=attempt.model,
            status=attempt.status,
            retry_reason=attempt.retry_reason,
            retryable=attempt.retryable,
            fence_token=fence_token if fence_token is not None else attempt.fence_token,
            prompt_original=attempt.prompt,
            prompt_effective=attempt.effective_prompt,
            prompt_hash=attempt.prompt_hash or _sha256(attempt.effective_prompt),
            prompt_size_bytes=attempt.prompt_size_bytes
            or _byte_size(attempt.effective_prompt),
            prompt_content_ref=attempt.prompt_content_ref,
            user_input_included=attempt.user_input_included,
            response_raw=attempt.raw_response,
            response_json=response_json,
            response_hash=attempt.response_hash or _sha256(attempt.raw_response),
            response_size_bytes=attempt.response_size_bytes
            or _byte_size(attempt.raw_response),
            response_content_ref=attempt.response_content_ref,
            validation_errors=tuple(attempt.validation_errors),
            input_tokens=attempt.usage.input_tokens,
            output_tokens=attempt.usage.output_tokens,
            total_tokens=attempt.usage.total_tokens,
            token_source=attempt.usage.source.value,
            queued_at=attempt.queued_at,
            started_at=attempt.started_at,
            first_token_at=attempt.first_token_at,
            finished_at=attempt.finished_at,
            duration_ms=attempt.duration_ms,
            provider_request_id=attempt.provider_request_id,
            provider_model_version=attempt.provider_model_version,
            estimated_cost=attempt.estimated_cost,
            currency=attempt.currency,
            pricing_version=attempt.pricing_version,
            error_json=stored_error,
        )
        await self.attempts.save(
            NodeAttempt(**attempt_values),
            ttl_seconds=self.attempt_ttl_seconds,
        )
        if fence_token is not None:
            current_fence = await self._current_fence(
                attempt.partition_id, attempt.pipeline_run_id
            )
            if current_fence != fence_token:
                raise StaleWorkerError("Fence alterado durante a persistencia da tentativa")
        run = await self.get_run(attempt.partition_id, attempt.pipeline_run_id)
        if run and attempt.execution_seq > run.last_execution_seq:
            await self.runs.advance_execution_sequence(
                attempt.partition_id,
                attempt.pipeline_run_id,
                run.last_execution_seq,
                attempt.execution_seq,
            )

    async def ensure_execution_sequence(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        execution_seq: int,
        fence_token: int,
    ) -> None:
        while True:
            run = await self.get_run(partition_id, pipeline_run_id)
            if run is None:
                raise StaleWorkerError("Run ausente ao reservar execution_seq")
            if run.fence_token != fence_token:
                raise StaleWorkerError("Worker perdeu o fence token")
            if run.last_execution_seq >= execution_seq:
                return
            if await self.runs.advance_execution_sequence(
                partition_id,
                pipeline_run_id,
                run.last_execution_seq,
                execution_seq,
            ):
                return

    async def list_attempts(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> list[AttemptRecord]:
        run = await self.get_run(partition_id, pipeline_run_id)
        if run is None:
            return []
        rows = await self.attempts.list_run(
            partition_id,
            pipeline_run_id,
            # Le tambem o primeiro sequence do bucket seguinte para reparar o
            # crash entre INSERT attempt e o CAS do high-water da run.
            max_execution_seq=run.last_execution_seq + 1,
        )
        winners: dict[tuple[str, int, int, UUID], AttemptRecord] = {}
        for row in rows:
            value = _attempt_from_row(row)
            if value.fence_token > run.fence_token:
                continue
            key = (value.node_id, value.visit, value.attempt, value.node_execution_id)
            previous = winners.get(key)
            if previous is None or value.fence_token > previous.fence_token:
                winners[key] = value
        values = list(winners.values())
        values.sort(key=lambda item: (item.execution_seq, item.attempt))
        return values

    async def save_checkpoint(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        checkpoint_seq: int,
        state: dict[str, Any],
        next_nodes: set[str],
        fence_token: int,
    ) -> None:
        current_fence = await self._current_fence(partition_id, pipeline_run_id)
        if current_fence != fence_token:
            raise StaleWorkerError("Worker perdeu o fence token")
        await self.checkpoints.save(
            GraphCheckpoint(
                partition_id=partition_id,
                pipeline_run_id=pipeline_run_id,
                checkpoint_seq=checkpoint_seq,
                state_version=1,
                state=state,
                next_nodes=frozenset(next_nodes),
            ),
            fence_token=fence_token,
            ttl_seconds=self.checkpoint_ttl_seconds,
        )

    async def latest_checkpoint(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> dict[str, Any] | None:
        current_fence = await self._current_fence(partition_id, pipeline_run_id)
        result = await self.checkpoints.session.execute(
            f"SELECT * FROM {self.checkpoints.table('graph_checkpoints_by_run')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s LIMIT 100",
            (partition_id, pipeline_run_id),
        )
        eligible = [
            item
            for item in list(result or ())
            if int(row_value(item, "fence_token", -1)) <= current_fence
        ]
        highest_fence = max(
            (int(row_value(item, "fence_token", -1)) for item in eligible),
            default=-1,
        )
        row = next(
            (
                item
                for item in eligible
                if int(row_value(item, "fence_token", -1)) == highest_fence
            ),
            None,
        )
        if row is None:
            return None
        return {
            "checkpoint_seq": int(row_value(row, "checkpoint_seq", 0)),
            "state": json_loads(row_value(row, "state_json")) or {},
            "next_nodes": sorted(row_value(row, "next_nodes", set())),
            "fence_token": int(row_value(row, "fence_token", 0)),
            "created_at": as_utc(row_value(row, "created_at")),
        }

    async def acquire_lease(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        worker_id: str,
        lease_seconds: int,
    ) -> LeaseRecord | None:
        lease = await self.leases.acquire(
            partition_id,
            pipeline_run_id,
            worker_id,
            lease_seconds=lease_seconds,
        )
        return _lease_record(lease) if lease else None

    async def renew_lease(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        lease: LeaseRecord,
        lease_seconds: int,
    ) -> LeaseRecord | None:
        from app.infrastructure.cassandra.repositories.reliability import Lease

        renewed = await self.leases.renew(
            partition_id,
            pipeline_run_id,
            Lease(
                lease_id=lease.lease_id,
                worker_id=lease.worker_id,
                fence_token=lease.fence_token,
                expires_at=lease.expires_at,
            ),
            lease_seconds=lease_seconds,
        )
        return _lease_record(renewed) if renewed else None

    async def release_lease(
        self, partition_id: str, pipeline_run_id: UUID, lease: LeaseRecord
    ) -> bool:
        from app.infrastructure.cassandra.repositories.reliability import Lease

        return await self.leases.release(
            partition_id,
            pipeline_run_id,
            Lease(
                lease_id=lease.lease_id,
                worker_id=lease.worker_id,
                fence_token=lease.fence_token,
                expires_at=lease.expires_at,
            ),
        )

    async def set_event_fence(
        self, partition_id: str, pipeline_run_id: UUID, fence_token: int
    ) -> bool:
        accepted = await self.events.set_fence(partition_id, pipeline_run_id, fence_token)
        if accepted:
            result = await self.runs.session.execute(
                f"UPDATE {self.runs.table('pipeline_run_by_id')} SET fence_token=%s "
                "WHERE partition_id=%s AND pipeline_run_id=%s IF fence_token < %s",
                (fence_token, partition_id, pipeline_run_id, fence_token),
            )
            if not was_applied(result):
                run = await self.get_run(partition_id, pipeline_run_id)
                if run is None or run.fence_token != fence_token:
                    return False
        return accepted

    async def append_event(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        event_type: str,
        data: dict[str, Any],
        fence_token: int,
        *,
        node_execution_id: UUID | None = None,
    ) -> EventRecord:
        try:
            sequence = await self.events.next_sequence(
                partition_id, pipeline_run_id, fence_token
            )
        except RuntimeError as exc:
            raise StaleWorkerError(str(exc)) from exc
        record = EventRecord(
            partition_id=partition_id,
            pipeline_run_id=pipeline_run_id,
            event_seq=sequence,
            event_id=uuid4(),
            type=event_type,
            occurred_at=datetime.now(UTC),
            data=data,
            fence_token=fence_token,
            node_execution_id=node_execution_id,
        )
        await self.events.append(
            RunEvent(
                partition_id=record.partition_id,
                pipeline_run_id=record.pipeline_run_id,
                event_seq=record.event_seq,
                event_id=record.event_id,
                event_type=record.type,
                occurred_at=record.occurred_at,
                payload=record.data,
                fence_token=record.fence_token,
                node_execution_id=record.node_execution_id,
            ),
            ttl_seconds=self.event_ttl_seconds,
        )
        return record

    async def list_events_after(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        after_sequence: int,
        *,
        limit: int = 500,
    ) -> list[EventRecord]:
        high_water = await self.last_event_sequence(partition_id, pipeline_run_id)
        rows = await self.events.list_until(
            partition_id,
            pipeline_run_id,
            after_sequence=after_sequence,
            last_sequence=high_water,
        )
        values = [_event_from_row(row) for row in rows]
        values.sort(key=lambda item: (item.event_seq, str(item.event_id)))
        return values[:limit]

    async def last_event_sequence(self, partition_id: str, pipeline_run_id: UUID) -> int:
        result = await self.events.session.execute(
            f"SELECT last_event_seq FROM {self.events.table('run_event_sequence_by_id')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s",
            (partition_id, pipeline_run_id),
        )
        row = result.one() if hasattr(result, "one") else next(iter(result or ()), None)
        return int(row_value(row, "last_event_seq", 0))

    async def _current_fence(self, partition_id: str, pipeline_run_id: UUID) -> int:
        result = await self.events.session.execute(
            f"SELECT fence_token FROM {self.events.table('run_event_sequence_by_id')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s",
            (partition_id, pipeline_run_id),
        )
        row = result.one() if hasattr(result, "one") else next(iter(result or ()), None)
        return int(row_value(row, "fence_token", -1))


def _to_cassandra_run(run: RunRecord) -> CassandraPipelineRun:
    return CassandraPipelineRun(
        partition_id=run.partition_id,
        pipeline_run_id=run.pipeline_run_id,
        pipeline_id=run.pipeline_id,
        pipeline_version=run.pipeline_version,
        run_number=run.run_number,
        requested_by=run.requested_by,
        input_payload=run.input,
        input_hash=run.input_hash,
        snapshot=run.snapshot,
        status=run.status.value,
        current_nodes=frozenset(run.current_nodes),
        created_at=run.created_at,
        started_at=run.started_at,
        finished_at=run.finished_at,
        duration_ms=run.duration_ms,
        input_tokens=run.usage.input_tokens,
        output_tokens=run.usage.output_tokens,
        total_tokens=run.usage.total_tokens,
        token_source=run.usage.source.value,
        last_event_seq=run.last_event_seq,
        last_execution_seq=run.last_execution_seq,
        fence_token=run.fence_token,
        cancellation_requested_at=run.cancellation_requested_at,
        error_json=run.error,
    )


def _run_from_row(row: Any) -> RunRecord:
    raw_input = row_value(row, "input_json")
    input_payload = json_loads(raw_input) if raw_input is not None else None
    total = int(row_value(row, "total_tokens", 0) or 0)
    raw_source = row_value(row, "token_source", "unavailable") or "unavailable"
    try:
        source = UsageSource(raw_source)
    except ValueError:
        source = UsageSource.UNAVAILABLE
    return RunRecord(
        partition_id=row_value(row, "partition_id"),
        pipeline_run_id=row_value(row, "pipeline_run_id"),
        pipeline_id=row_value(row, "pipeline_id"),
        pipeline_version=int(row_value(row, "pipeline_version", 1)),
        run_number=int(row_value(row, "run_number", 1)),
        requested_by=row_value(row, "requested_by", "anonymous") or "anonymous",
        input=input_payload,
        input_hash=row_value(row, "input_hash", ""),
        snapshot=json_loads(row_value(row, "snapshot_json")) or {},
        status=PipelineStatus(row_value(row, "status", "queued")),
        current_nodes=sorted(row_value(row, "current_nodes", set()) or set()),
        usage=TokenUsage(
            input_tokens=int(row_value(row, "input_tokens", 0) or 0),
            output_tokens=int(row_value(row, "output_tokens", 0) or 0),
            total_tokens=total,
            source=source,
        ),
        created_at=_aware(row_value(row, "created_at")),
        started_at=as_utc(row_value(row, "started_at")),
        finished_at=as_utc(row_value(row, "finished_at")),
        duration_ms=row_value(row, "duration_ms"),
        cancellation_requested_at=row_value(row, "cancellation_requested_at"),
        error=json_loads(row_value(row, "error_json")),
        last_event_seq=int(row_value(row, "last_event_seq", 0) or 0),
        last_execution_seq=int(row_value(row, "last_execution_seq", 0) or 0),
        fence_token=int(row_value(row, "fence_token", 0) or 0),
    )


def _attempt_from_row(row: Any) -> AttemptRecord:
    answer = json_loads(row_value(row, "response_json"))
    if (
        isinstance(answer, dict)
        and answer.get("__answer_envelope_version__") == 1
        and set(answer) == {"__answer_envelope_version__", "value"}
    ):
        answer = answer["value"]
    total = int(row_value(row, "total_tokens", 0) or 0)
    token_source = row_value(row, "token_source", "unavailable")
    try:
        source = UsageSource(token_source)
    except ValueError:
        source = UsageSource.UNAVAILABLE
    error_payload = json_loads(row_value(row, "error_json"))
    orchestration = (
        error_payload.get("orchestration", {})
        if isinstance(error_payload, dict)
        else {}
    )
    public_error = error_payload
    if isinstance(error_payload, dict) and "orchestration" in error_payload:
        public_error = {
            key: value
            for key, value in error_payload.items()
            if key != "orchestration"
        } or None
    return AttemptRecord(
        partition_id=row_value(row, "partition_id"),
        pipeline_run_id=row_value(row, "pipeline_run_id"),
        node_execution_id=row_value(row, "node_execution_id"),
        execution_seq=int(row_value(row, "execution_seq", 1)),
        attempt=int(row_value(row, "attempt_no", 1)),
        visit=int(row_value(row, "visit_no", 1)),
        iteration=int(row_value(row, "iteration_no", 1)),
        node=orchestration.get("node_name") or row_value(row, "node_id", ""),
        node_id=row_value(row, "node_id", ""),
        node_version=int(row_value(row, "node_version", 1)),
        agent=orchestration.get("agent_name") or row_value(row, "agent_id", ""),
        agent_id=row_value(row, "agent_id", ""),
        agent_version=int(row_value(row, "agent_version", 1)),
        llm_config_id=row_value(row, "llm_config_id", ""),
        llm_config_version=int(row_value(row, "llm_config_version", 1)),
        provider=row_value(row, "provider", ""),
        model=row_value(row, "model", ""),
        status=row_value(row, "status", "failed"),
        prompt=row_value(row, "prompt_original"),
        effective_prompt=row_value(row, "prompt_effective"),
        prompt_hash=row_value(row, "prompt_hash"),
        prompt_size_bytes=int(row_value(row, "prompt_size_bytes", 0) or 0),
        prompt_content_ref=row_value(row, "prompt_content_ref"),
        user_input_included=bool(row_value(row, "user_input_included", True)),
        raw_response=row_value(row, "response_raw"),
        answer=answer,
        response_hash=row_value(row, "response_hash"),
        response_size_bytes=int(row_value(row, "response_size_bytes", 0) or 0),
        response_content_ref=row_value(row, "response_content_ref"),
        validation_errors=list(row_value(row, "validation_errors", []) or []),
        retry_reason=row_value(
            row, "retry_reason", orchestration.get("retry_reason")
        ),
        retryable=bool(
            row_value(row, "retryable", orchestration.get("retryable", False))
        ),
        fence_token=int(row_value(row, "fence_token", 0) or 0),
        usage=TokenUsage(
            input_tokens=int(row_value(row, "input_tokens", 0) or 0),
            output_tokens=int(row_value(row, "output_tokens", 0) or 0),
            total_tokens=total,
            source=source,
        ),
        queued_at=as_utc(row_value(row, "queued_at")),
        started_at=_aware(row_value(row, "started_at")),
        first_token_at=as_utc(row_value(row, "first_token_at")),
        finished_at=_aware(row_value(row, "finished_at")),
        duration_ms=row_value(row, "duration_ms"),
        provider_request_id=row_value(row, "provider_request_id"),
        provider_model_version=row_value(row, "provider_model_version"),
        estimated_cost=_decimal_to_str(row_value(row, "estimated_cost")),
        currency=row_value(row, "currency"),
        pricing_version=row_value(row, "pricing_version"),
        error=public_error,
    )


def _event_from_row(row: Any) -> EventRecord:
    return EventRecord(
        partition_id=row_value(row, "partition_id"),
        pipeline_run_id=row_value(row, "pipeline_run_id"),
        event_seq=int(row_value(row, "event_seq")),
        event_id=row_value(row, "event_id"),
        type=row_value(row, "event_type"),
        occurred_at=_aware(row_value(row, "occurred_at")),
        data=json_loads(row_value(row, "payload_json")) or {},
        fence_token=int(row_value(row, "fence_token", 0)),
        node_execution_id=row_value(row, "node_execution_id"),
    )


def _lease_record(value: Any) -> LeaseRecord:
    return LeaseRecord(
        lease_id=value.lease_id,
        worker_id=value.worker_id,
        fence_token=value.fence_token,
        expires_at=value.expires_at,
    )


def _month_buckets(start: datetime | None, end: datetime | None) -> list[str]:
    finish = _aware(end) if end else datetime.now(UTC)
    begin = _aware(start) if start else finish - timedelta(days=365)
    if begin > finish:
        return []
    current = date(begin.year, begin.month, 1)
    final = date(finish.year, finish.month, 1)
    values: list[str] = []
    while current <= final and len(values) < 25:
        values.append(current.strftime("%Y-%m"))
        days = monthrange(current.year, current.month)[1]
        current += timedelta(days=days)
    return list(reversed(values))


def _day_buckets(start: datetime | None, end: datetime | None) -> list[str]:
    finish_datetime = _aware(end) if end else datetime.now(UTC)
    finish = finish_datetime.date()
    begin = (_aware(start) if start else finish_datetime - timedelta(days=30)).date()
    if begin > finish:
        return []
    values: list[str] = []
    current = begin
    while current <= finish and len(values) < 366:
        values.append(current.isoformat())
        current += timedelta(days=1)
    return list(reversed(values))


def _matches_time(run: RunRecord, filters: RunFilters) -> bool:
    value = run.started_at or run.created_at
    return not (
        (filters.started_from and value < _aware(filters.started_from))
        or (filters.started_to and value > _aware(filters.started_to))
    )


def _aware(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _json_or_none(value: Any) -> str | None:
    if value is None:
        return None
    from app.infrastructure.cassandra.codec import json_dumps

    return json_dumps(value)


def _sha256(value: str | None) -> str | None:
    if value is None:
        return None
    import hashlib

    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _byte_size(value: str | None) -> int:
    return len(value.encode("utf-8")) if value is not None else 0


def _decimal_to_str(value: Decimal | None) -> str | None:
    return str(value) if value is not None else None
