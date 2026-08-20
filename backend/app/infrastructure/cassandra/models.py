from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class VersionedDefinition:
    partition_id: str
    definition_id: str
    version: int
    name: str
    payload: dict[str, Any]
    checksum: str
    created_by: str
    created_at: datetime = field(default_factory=utc_now)


@dataclass(frozen=True, slots=True)
class PipelineRun:
    partition_id: str
    pipeline_run_id: UUID
    pipeline_id: str
    pipeline_version: int
    run_number: int
    requested_by: str
    input_payload: dict[str, Any]
    input_hash: str
    snapshot: dict[str, Any]
    status: str = "queued"
    current_nodes: frozenset[str] = frozenset()
    created_at: datetime = field(default_factory=utc_now)
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    token_source: str = "unavailable"
    estimated_cost: str | None = None
    currency: str | None = None
    last_event_seq: int = 0
    last_execution_seq: int = 0
    last_projected_seq: int = 0
    fence_token: int = 0
    cancellation_requested_at: datetime | None = None
    error_json: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class NodeAttempt:
    partition_id: str
    pipeline_run_id: UUID
    node_execution_id: UUID
    execution_seq: int
    attempt_no: int
    visit_no: int
    iteration_no: int
    node_id: str
    node_version: int
    agent_id: str
    agent_version: int
    llm_config_id: str
    llm_config_version: int
    provider: str
    model: str
    status: str
    retry_reason: str | None = None
    retryable: bool = False
    fence_token: int = 0
    prompt_original: str | None = None
    prompt_effective: str | None = None
    prompt_hash: str | None = None
    prompt_size_bytes: int = 0
    prompt_content_ref: str | None = None
    prompt_mime_type: str | None = "text/plain"
    user_input_included: bool = True
    response_raw: str | None = None
    response_json: dict[str, Any] | None = None
    response_hash: str | None = None
    response_size_bytes: int = 0
    response_content_ref: str | None = None
    response_mime_type: str | None = "application/json"
    validation_errors: tuple[str, ...] = ()
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    token_source: str = "unavailable"
    queued_at: datetime | None = None
    started_at: datetime | None = None
    first_token_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    provider_request_id: str | None = None
    provider_model_version: str | None = None
    estimated_cost: str | None = None
    currency: str | None = None
    pricing_version: str | None = None
    error_json: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class RunEvent:
    partition_id: str
    pipeline_run_id: UUID
    event_seq: int
    event_id: UUID
    event_type: str
    occurred_at: datetime
    payload: dict[str, Any]
    fence_token: int
    node_execution_id: UUID | None = None


@dataclass(frozen=True, slots=True)
class GraphCheckpoint:
    partition_id: str
    pipeline_run_id: UUID
    checkpoint_seq: int
    state_version: int
    state: dict[str, Any]
    next_nodes: frozenset[str]
    created_at: datetime = field(default_factory=utc_now)
