"""Portas usadas pela API e pelo worker.

O adaptador Cassandra e o armazenamento em memoria implementam este contrato.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from app.application.commands import RunPipelineCommand
from app.application.models import (
    AttemptRecord,
    EventRecord,
    LeaseRecord,
    RunFilters,
    RunRecord,
)


class CommandPublisher(Protocol):
    async def publish_run(self, command: RunPipelineCommand) -> None: ...


class RunStore(Protocol):
    async def reserve_idempotency(
        self,
        partition_id: str,
        key: str,
        request_hash: str,
        pipeline_run_id: UUID,
    ) -> tuple[bool, UUID]: ...

    async def next_run_number(self, partition_id: str, pipeline_id: str) -> int: ...

    async def create_run(self, run: RunRecord) -> bool: ...

    async def get_run(self, partition_id: str, pipeline_run_id: UUID) -> RunRecord | None: ...

    async def list_runs(
        self,
        partition_id: str,
        filters: RunFilters,
        *,
        limit: int = 500,
    ) -> list[RunRecord]: ...

    async def request_cancel(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        requested_at: datetime,
        requested_by: str,
    ) -> bool: ...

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
    ) -> bool: ...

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
    ) -> None: ...

    async def ensure_execution_sequence(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        execution_seq: int,
        fence_token: int,
    ) -> None: ...

    async def save_attempt(
        self, attempt: AttemptRecord, *, fence_token: int | None = None
    ) -> None: ...

    async def list_attempts(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> list[AttemptRecord]: ...

    async def save_checkpoint(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        checkpoint_seq: int,
        state: dict[str, Any],
        next_nodes: set[str],
        fence_token: int,
    ) -> None: ...

    async def latest_checkpoint(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> dict[str, Any] | None: ...

    async def acquire_lease(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        worker_id: str,
        lease_seconds: int,
    ) -> LeaseRecord | None: ...

    async def renew_lease(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        lease: LeaseRecord,
        lease_seconds: int,
    ) -> LeaseRecord | None: ...

    async def release_lease(
        self, partition_id: str, pipeline_run_id: UUID, lease: LeaseRecord
    ) -> bool: ...

    async def set_event_fence(
        self, partition_id: str, pipeline_run_id: UUID, fence_token: int
    ) -> bool: ...

    async def append_event(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        event_type: str,
        data: dict[str, Any],
        fence_token: int,
        *,
        node_execution_id: UUID | None = None,
    ) -> EventRecord: ...

    async def list_events_after(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        after_sequence: int,
        *,
        limit: int = 500,
    ) -> list[EventRecord]: ...

    async def last_event_sequence(self, partition_id: str, pipeline_run_id: UUID) -> int: ...
