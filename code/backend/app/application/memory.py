"""Adaptadores em memoria para testes, desenvolvimento e fallback explicito."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from app.application.commands import RunPipelineCommand
from app.application.errors import ConflictError, StaleWorkerError
from app.application.models import (
    AttemptRecord,
    EventRecord,
    LeaseRecord,
    RunFilters,
    RunRecord,
)
from app.domain import PipelineStatus, TokenUsage


class InMemoryCommandPublisher:
    def __init__(self) -> None:
        self.commands: list[RunPipelineCommand] = []
        self.available = True

    async def publish_run(self, command: RunPipelineCommand) -> None:
        if not self.available:
            raise RuntimeError("Broker indisponivel")
        self.commands.append(command.model_copy(deep=True))


class InMemoryRunStore:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._runs: dict[tuple[str, UUID], RunRecord] = {}
        self._idempotency: dict[tuple[str, str], tuple[str, UUID]] = {}
        self._run_numbers: dict[tuple[str, str], int] = defaultdict(int)
        self._attempts: dict[tuple[str, UUID], list[AttemptRecord]] = defaultdict(list)
        self._events: dict[tuple[str, UUID], list[EventRecord]] = defaultdict(list)
        self._event_fences: dict[tuple[str, UUID], int] = {}
        self._leases: dict[tuple[str, UUID], LeaseRecord] = {}
        self._checkpoints: dict[tuple[str, UUID], list[dict[str, Any]]] = defaultdict(list)

    async def reserve_idempotency(
        self,
        partition_id: str,
        key: str,
        request_hash: str,
        pipeline_run_id: UUID,
    ) -> tuple[bool, UUID]:
        async with self._lock:
            existing = self._idempotency.get((partition_id, key))
            if existing:
                existing_hash, existing_run_id = existing
                if existing_hash != request_hash:
                    raise ConflictError(
                        "Idempotency-Key ja foi usada com um payload diferente"
                    )
                return False, existing_run_id
            self._idempotency[(partition_id, key)] = (request_hash, pipeline_run_id)
            return True, pipeline_run_id

    async def next_run_number(self, partition_id: str, pipeline_id: str) -> int:
        async with self._lock:
            key = (partition_id, pipeline_id)
            self._run_numbers[key] += 1
            return self._run_numbers[key]

    async def create_run(self, run: RunRecord) -> bool:
        async with self._lock:
            key = (run.partition_id, run.pipeline_run_id)
            if key in self._runs:
                return False
            self._runs[key] = run.model_copy(deep=True)
            self._event_fences[key] = 0
            return True

    async def get_run(self, partition_id: str, pipeline_run_id: UUID) -> RunRecord | None:
        run = self._runs.get((partition_id, pipeline_run_id))
        return run.model_copy(deep=True) if run else None

    async def list_runs(
        self,
        partition_id: str,
        filters: RunFilters,
        *,
        limit: int = 500,
    ) -> list[RunRecord]:
        values = [run for (part, _), run in self._runs.items() if part == partition_id]
        if filters.pipeline_id:
            values = [run for run in values if run.pipeline_id == filters.pipeline_id]
        if filters.status:
            values = [run for run in values if run.status == filters.status]
        if filters.started_from:
            values = [
                run
                for run in values
                if (run.started_at or run.created_at) >= filters.started_from
            ]
        if filters.started_to:
            values = [
                run
                for run in values
                if (run.started_at or run.created_at) <= filters.started_to
            ]
        if filters.model or filters.agent:
            matching: set[UUID] = set()
            for (part, run_id), attempts in self._attempts.items():
                if part != partition_id:
                    continue
                if any(
                    (not filters.model or attempt.model == filters.model)
                    and (not filters.agent or attempt.agent_id == filters.agent)
                    for attempt in attempts
                ):
                    matching.add(run_id)
            values = [run for run in values if run.pipeline_run_id in matching]
        values.sort(key=lambda item: (item.started_at or item.created_at), reverse=True)
        return [value.model_copy(deep=True) for value in values[:limit]]

    async def request_cancel(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        requested_at: datetime,
        requested_by: str,
    ) -> bool:
        del requested_by
        async with self._lock:
            key = (partition_id, pipeline_run_id)
            run = self._runs.get(key)
            if run is None or run.status not in {
                PipelineStatus.QUEUED,
                PipelineStatus.RUNNING,
            }:
                return False
            self._runs[key] = run.model_copy(
                update={
                    "status": PipelineStatus.CANCELLING,
                    "cancellation_requested_at": requested_at,
                },
                deep=True,
            )
            return True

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
        async with self._lock:
            key = (partition_id, pipeline_run_id)
            run = self._runs.get(key)
            if (
                run is None
                or run.status.value != from_status
                or (fence_token is not None and run.fence_token != fence_token)
            ):
                return False
            changes: dict[str, Any] = {
                "status": PipelineStatus(to_status),
                "current_nodes": sorted(current_nodes or set()),
            }
            if started_at is not None:
                changes["started_at"] = started_at
            if finished_at is not None:
                changes["finished_at"] = finished_at
            if duration_ms is not None:
                changes["duration_ms"] = duration_ms
            if error is not None:
                changes["error"] = deepcopy(error)
            self._runs[key] = run.model_copy(update=changes, deep=True)
            return True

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
        async with self._lock:
            key = (partition_id, pipeline_run_id)
            run = self._runs[key]
            if fence_token is not None and run.fence_token != fence_token:
                raise StaleWorkerError("Fence token expirado")
            if last_event_seq < run.last_event_seq:
                # Projecoes podem terminar fora de ordem em callbacks
                # concorrentes. Nunca permita que um high-water antigo reverta
                # totais mais novos.
                return
            self._runs[key] = run.model_copy(
                update={
                    "usage": TokenUsage(
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        total_tokens=total_tokens,
                        source=token_source,
                    ),
                    "last_event_seq": max(run.last_event_seq, last_event_seq),
                },
                deep=True,
            )

    async def save_attempt(
        self, attempt: AttemptRecord, *, fence_token: int | None = None
    ) -> None:
        async with self._lock:
            key = (attempt.partition_id, attempt.pipeline_run_id)
            if fence_token is not None and self._event_fences.get(key) != fence_token:
                raise StaleWorkerError("Fence token expirado")
            identity = (attempt.execution_seq, attempt.attempt, attempt.node_execution_id)
            if not any(
                (item.execution_seq, item.attempt, item.node_execution_id) == identity
                for item in self._attempts[key]
            ):
                self._attempts[key].append(attempt.model_copy(deep=True))
                self._attempts[key].sort(key=lambda item: (item.execution_seq, item.attempt))
            run = self._runs.get(key)
            if run and attempt.execution_seq > run.last_execution_seq:
                self._runs[key] = run.model_copy(
                    update={"last_execution_seq": attempt.execution_seq}, deep=True
                )

    async def ensure_execution_sequence(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        execution_seq: int,
        fence_token: int,
    ) -> None:
        async with self._lock:
            key = (partition_id, pipeline_run_id)
            run = self._runs.get(key)
            if run is None or self._event_fences.get(key) != fence_token:
                raise StaleWorkerError("Fence token expirado")
            if execution_seq > run.last_execution_seq:
                self._runs[key] = run.model_copy(
                    update={"last_execution_seq": execution_seq}, deep=True
                )

    async def list_attempts(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> list[AttemptRecord]:
        return [
            item.model_copy(deep=True)
            for item in self._attempts.get((partition_id, pipeline_run_id), [])
        ]

    async def save_checkpoint(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        checkpoint_seq: int,
        state: dict[str, Any],
        next_nodes: set[str],
        fence_token: int,
    ) -> None:
        key = (partition_id, pipeline_run_id)
        if self._event_fences.get(key) != fence_token:
            raise StaleWorkerError("Fence token expirado")
        checkpoint = {
            "checkpoint_seq": checkpoint_seq,
            "state": deepcopy(state),
            "next_nodes": sorted(next_nodes),
            "fence_token": fence_token,
            "created_at": datetime.now(UTC),
        }
        async with self._lock:
            current = self._checkpoints[key]
            current[:] = [
                item
                for item in current
                if not (
                    item["checkpoint_seq"] == checkpoint_seq
                    and item["fence_token"] == fence_token
                )
            ]
            current.append(checkpoint)
            current.sort(
                key=lambda item: (item["fence_token"], item["checkpoint_seq"]),
                reverse=True,
            )

    async def latest_checkpoint(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> dict[str, Any] | None:
        values = self._checkpoints.get((partition_id, pipeline_run_id), [])
        return deepcopy(values[0]) if values else None

    async def acquire_lease(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        worker_id: str,
        lease_seconds: int,
    ) -> LeaseRecord | None:
        now = datetime.now(UTC)
        key = (partition_id, pipeline_run_id)
        async with self._lock:
            existing = self._leases.get(key)
            if existing and existing.expires_at > now:
                return None
            fence = (existing.fence_token if existing else 0) + 1
            lease = LeaseRecord(
                lease_id=uuid4(),
                worker_id=worker_id,
                fence_token=fence,
                expires_at=now + timedelta(seconds=lease_seconds),
            )
            self._leases[key] = lease
            return lease.model_copy(deep=True)

    async def renew_lease(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        lease: LeaseRecord,
        lease_seconds: int,
    ) -> LeaseRecord | None:
        key = (partition_id, pipeline_run_id)
        async with self._lock:
            current = self._leases.get(key)
            if not current or (
                current.lease_id != lease.lease_id
                or current.fence_token != lease.fence_token
            ):
                return None
            renewed = lease.model_copy(
                update={
                    "expires_at": datetime.now(UTC) + timedelta(seconds=lease_seconds)
                }
            )
            self._leases[key] = renewed
            return renewed.model_copy(deep=True)

    async def release_lease(
        self, partition_id: str, pipeline_run_id: UUID, lease: LeaseRecord
    ) -> bool:
        key = (partition_id, pipeline_run_id)
        async with self._lock:
            current = self._leases.get(key)
            if not current or (
                current.lease_id != lease.lease_id
                or current.fence_token != lease.fence_token
            ):
                return False
            self._leases[key] = current.model_copy(
                update={"expires_at": datetime.now(UTC)}
            )
            return True

    async def set_event_fence(
        self, partition_id: str, pipeline_run_id: UUID, fence_token: int
    ) -> bool:
        key = (partition_id, pipeline_run_id)
        async with self._lock:
            current = self._event_fences.get(key, -1)
            if fence_token < current:
                return False
            self._event_fences[key] = fence_token
            run = self._runs.get(key)
            if run:
                self._runs[key] = run.model_copy(update={"fence_token": fence_token})
            return True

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
        key = (partition_id, pipeline_run_id)
        async with self._lock:
            if self._event_fences.get(key) != fence_token:
                raise StaleWorkerError("Fence token expirado")
            event = EventRecord(
                partition_id=partition_id,
                pipeline_run_id=pipeline_run_id,
                event_seq=len(self._events[key]) + 1,
                event_id=uuid4(),
                type=event_type,
                data=deepcopy(data),
                fence_token=fence_token,
                node_execution_id=node_execution_id,
            )
            self._events[key].append(event)
            run = self._runs.get(key)
            if run:
                self._runs[key] = run.model_copy(
                    update={"last_event_seq": event.event_seq}, deep=True
                )
            return event.model_copy(deep=True)

    async def list_events_after(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        after_sequence: int,
        *,
        limit: int = 500,
    ) -> list[EventRecord]:
        return [
            event.model_copy(deep=True)
            for event in self._events.get((partition_id, pipeline_run_id), [])
            if event.event_seq > after_sequence
        ][:limit]

    async def last_event_sequence(self, partition_id: str, pipeline_run_id: UUID) -> int:
        events = self._events.get((partition_id, pipeline_run_id), [])
        return events[-1].event_seq if events else 0
