from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.application.models import AttemptRecord, EventRecord, PipelineSummary, RunRecord


class ApiModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class StartRunRequest(ApiModel):
    partition_id: str = Field(min_length=1, max_length=128)
    pipeline_id: str = Field(min_length=1, max_length=200)
    pipeline_version: int = Field(ge=1)
    input: Any


class UsageResponse(ApiModel):
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    source: str = "unavailable"


class ErrorResponse(ApiModel):
    type: str
    message: str
    details: dict[str, Any] | None = None


class PipelineResponse(ApiModel):
    pipeline_id: str
    name: str
    description: str = ""
    version: int
    kind: str
    nodes: list[dict[str, Any]]
    edges: list[dict[str, Any]]
    updated_at: datetime | None = None

    @classmethod
    def from_summary(cls, value: PipelineSummary) -> PipelineResponse:
        return cls(**value.model_dump(exclude={"partition_id"}))


class PipelineListResponse(ApiModel):
    items: list[PipelineResponse]


class RunResponse(ApiModel):
    partition_id: str
    pipeline_run_id: UUID
    pipeline_id: str
    pipeline_name: str | None = None
    pipeline_version: int
    run_number: int
    status: str
    current_nodes: list[str]
    usage: UsageResponse
    input: Any
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    nodes: list[dict[str, Any]] = Field(default_factory=list)
    edges: list[dict[str, Any]] = Field(default_factory=list)
    error: ErrorResponse | None = None

    @classmethod
    def from_record(cls, run: RunRecord) -> RunResponse:
        pipeline = run.snapshot.get("pipeline", {})
        agents = run.snapshot.get("agents", {})
        llms = run.snapshot.get("llms", {})
        nodes: list[dict[str, Any]] = []
        for node in pipeline.get("nodes", []):
            agent_key = f"{node.get('agent_id')}@{node.get('agent_version')}"
            llm_key = f"{node.get('llm_config_id')}@{node.get('llm_config_version')}"
            agent = agents.get(agent_key, {})
            llm = llms.get(llm_key, {})
            nodes.append(
                {
                    "id": node.get("node_id") or node.get("name"),
                    "name": node.get("name"),
                    # O tipo do estado precisa vir do snapshot: sem ele, a interface
                    # desenha uma verificação ou um estado final como se fossem agentes.
                    "kind": node.get("node_kind"),
                    "agent": agent.get("name") or node.get("agent_id"),
                    "agent_id": node.get("agent_id"),
                    "model": llm.get("model"),
                    "llm_config_id": node.get("llm_config_id"),
                    "outcome": node.get("outcome"),
                    "reads": node.get("reads") or [],
                    "writes": node.get("writes"),
                    "expression": node.get("expression"),
                    "max_visits": node.get("max_visits"),
                    "status": "running"
                    if node.get("name") in run.current_nodes
                    else None,
                }
            )
        return cls(
            partition_id=run.partition_id,
            pipeline_run_id=run.pipeline_run_id,
            pipeline_id=run.pipeline_id,
            pipeline_name=pipeline.get("name"),
            pipeline_version=run.pipeline_version,
            run_number=run.run_number,
            status=run.status.value,
            current_nodes=run.current_nodes,
            usage=UsageResponse(**run.usage.model_dump(mode="json")),
            input=run.input,
            created_at=run.created_at,
            started_at=run.started_at,
            finished_at=run.finished_at,
            duration_ms=run.duration_ms,
            nodes=nodes,
            edges=pipeline.get("edges", []),
            error=_error_response(run.error),
        )


class RunListResponse(ApiModel):
    items: list[RunResponse]
    next_cursor: str | None = None


class AttemptResponse(ApiModel):
    node_execution_id: UUID
    execution_seq: int
    node: str
    node_id: str
    agent: str
    provider: str
    model: str
    attempt: int
    visit: int
    prompt: str | None = None
    effective_prompt: str | None = None
    raw_response: str | None = None
    answer: Any = None
    validation_error: str | None = None
    retry_reason: str | None = None
    retryable: bool = False
    error: ErrorResponse | None = None
    usage: UsageResponse
    queued_at: datetime | None = None
    started_at: datetime | None = None
    first_token_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = None
    status: str

    @classmethod
    def from_record(cls, value: AttemptRecord) -> AttemptResponse:
        return cls(
            node_execution_id=value.node_execution_id,
            execution_seq=value.execution_seq,
            node=value.node,
            node_id=value.node_id,
            agent=value.agent,
            provider=value.provider,
            model=value.model,
            attempt=value.attempt,
            visit=value.visit,
            prompt=value.prompt,
            effective_prompt=value.effective_prompt,
            raw_response=value.raw_response,
            answer=value.answer,
            validation_error="; ".join(value.validation_errors) or None,
            retry_reason=value.retry_reason,
            retryable=value.retryable,
            error=_error_response(value.error),
            usage=UsageResponse(**value.usage.model_dump(mode="json")),
            queued_at=value.queued_at,
            started_at=value.started_at,
            first_token_at=value.first_token_at,
            finished_at=value.finished_at,
            duration_ms=value.duration_ms,
            status=value.status,
        )


class AttemptListResponse(ApiModel):
    items: list[AttemptResponse]


class EventResponse(ApiModel):
    event_id: UUID
    event_seq: int
    type: str
    occurred_at: datetime
    pipeline_run_id: UUID
    node_id: str | None = None
    data: dict[str, Any]

    @classmethod
    def from_record(cls, value: EventRecord) -> EventResponse:
        return cls(
            event_id=value.event_id,
            event_seq=value.event_seq,
            type=value.type,
            occurred_at=value.occurred_at,
            pipeline_run_id=value.pipeline_run_id,
            node_id=value.data.get("node_id") or value.data.get("node"),
            data=value.data,
        )


def _error_response(value: Any) -> ErrorResponse | None:
    if value is None:
        return None
    if isinstance(value, dict):
        error_type = str(value.get("type") or "Error")
        message = value.get("message") or value.get("detail")
        details = {
            str(key): item
            for key, item in value.items()
            if key not in {"type", "message", "detail"}
        }
        if message is None:
            message = json.dumps(value, ensure_ascii=False, default=str)
        return ErrorResponse(
            type=error_type,
            message=str(message),
            details=details or None,
        )
    return ErrorResponse(type=type(value).__name__, message=str(value))
