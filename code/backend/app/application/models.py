"""Modelos internos da camada de aplicacao.

Eles isolam FastAPI e o worker do formato de linhas do Cassandra. Os mesmos
contratos sao usados pelo armazenamento em memoria dos testes de contrato.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.domain import PipelineStatus, TokenUsage, utc_now


class ApplicationModel(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)


class PipelineSummary(ApplicationModel):
    partition_id: str
    pipeline_id: str
    version: int = Field(ge=1)
    name: str
    description: str = ""
    kind: str
    nodes: list[dict[str, Any]] = Field(default_factory=list)
    edges: list[dict[str, Any]] = Field(default_factory=list)
    updated_at: datetime | None = None


class RunRecord(ApplicationModel):
    partition_id: str
    pipeline_run_id: UUID
    pipeline_id: str
    pipeline_version: int = Field(ge=1)
    run_number: int = Field(ge=1)
    requested_by: str = "anonymous"
    input: Any
    input_hash: str
    snapshot: dict[str, Any] = Field(default_factory=dict)
    status: PipelineStatus = PipelineStatus.QUEUED
    current_nodes: list[str] = Field(default_factory=list)
    usage: TokenUsage = Field(default_factory=TokenUsage)
    created_at: datetime = Field(default_factory=utc_now)
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = Field(default=None, ge=0)
    cancellation_requested_at: datetime | None = None
    error: dict[str, Any] | None = None
    last_event_seq: int = Field(default=0, ge=0)
    last_execution_seq: int = Field(default=0, ge=0)
    fence_token: int = Field(default=0, ge=0)


class AttemptRecord(ApplicationModel):
    partition_id: str
    pipeline_run_id: UUID
    node_execution_id: UUID
    execution_seq: int = Field(ge=1)
    attempt: int = Field(ge=1)
    visit: int = Field(default=1, ge=1)
    iteration: int = Field(default=1, ge=1)
    node: str
    node_id: str
    node_version: int = Field(default=1, ge=1)
    agent: str
    agent_id: str
    agent_version: int = Field(default=1, ge=1)
    llm_config_id: str
    llm_config_version: int = Field(default=1, ge=1)
    provider: str
    model: str
    status: str
    prompt: str | None = None
    effective_prompt: str | None = None
    prompt_hash: str | None = None
    prompt_size_bytes: int = Field(default=0, ge=0)
    prompt_content_ref: str | None = None
    user_input_included: bool = True
    raw_response: str | None = None
    answer: Any = None
    response_hash: str | None = None
    response_size_bytes: int = Field(default=0, ge=0)
    response_content_ref: str | None = None
    validation_errors: list[str] = Field(default_factory=list)
    retry_reason: str | None = None
    retryable: bool = False
    fence_token: int = Field(default=0, ge=0)
    usage: TokenUsage = Field(default_factory=TokenUsage)
    queued_at: datetime | None = None
    started_at: datetime | None = None
    first_token_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = Field(default=None, ge=0)
    provider_request_id: str | None = None
    provider_model_version: str | None = None
    estimated_cost: str | None = None
    currency: str | None = None
    pricing_version: str | None = None
    error: dict[str, Any] | None = None


class EventRecord(ApplicationModel):
    partition_id: str
    pipeline_run_id: UUID
    event_seq: int = Field(ge=1)
    event_id: UUID
    type: str
    occurred_at: datetime = Field(default_factory=utc_now)
    data: dict[str, Any] = Field(default_factory=dict)
    fence_token: int = Field(default=0, ge=0)
    node_execution_id: UUID | None = None


class LeaseRecord(ApplicationModel):
    lease_id: UUID
    worker_id: str
    fence_token: int = Field(ge=1)
    expires_at: datetime


class RunFilters(ApplicationModel):
    pipeline_id: str | None = None
    status: PipelineStatus | None = None
    started_from: datetime | None = None
    started_to: datetime | None = None
    model: str | None = None
    agent: str | None = None

    @field_validator("started_from", "started_to")
    @classmethod
    def normalize_timezone(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)

    @model_validator(mode="after")
    def validate_interval(self) -> RunFilters:
        if self.started_from and self.started_to and self.started_from > self.started_to:
            raise ValueError("started_from deve ser anterior a started_to")
        return self


class RunPage(ApplicationModel):
    items: list[RunRecord]
    next_cursor: str | None = None


class PipelinePage(ApplicationModel):
    items: list[PipelineSummary]
