"""Contratos de domínio versionados e independentes da persistência."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator


def utc_now() -> datetime:
    return datetime.now(UTC)


_SENSITIVE_PARAMETER_KEYS = {
    "access_token",
    "api_key",
    "apikey",
    "auth_token",
    "authorization",
    "bearer_token",
    "client_secret",
    "credential",
    "credential_ref",
    "credentials",
    "password",
    "passwd",
    "private_key",
    "proxy_authorization",
    "refresh_token",
    "secret",
    "token",
}


def _find_sensitive_parameter(value: Any, path: str = "parameters") -> str | None:
    if isinstance(value, dict):
        for key, nested in value.items():
            normalized = str(key).strip().lower().replace("-", "_")
            nested_path = f"{path}.{key}"
            if normalized in _SENSITIVE_PARAMETER_KEYS:
                return nested_path
            found = _find_sensitive_parameter(nested, nested_path)
            if found:
                return found
    elif isinstance(value, (list, tuple)):
        for index, nested in enumerate(value):
            found = _find_sensitive_parameter(nested, f"{path}[{index}]")
            if found:
                return found
    return None


class DomainModel(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)


class LLMProvider(StrEnum):
    OLLAMA = "ollama"
    FAKE = "fake"
    OPENAI = "openai"
    ANTHROPIC = "anthropic"


class InputPolicy(StrEnum):
    INCLUDE = "include"
    IGNORE_USER = "ignore_user"


class PipelineKind(StrEnum):
    SINGLE_NODE = "single_node"
    CHAIN = "chain"
    GRAPH = "graph"


class JoinPolicy(StrEnum):
    """Define when a node with multiple predecessors becomes runnable."""

    ANY = "any"
    ALL = "all"


class PipelineStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"


class NodeStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    INVALID_RESPONSE = "invalid_response"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"


class UsageSource(StrEnum):
    PROVIDER = "provider"
    ESTIMATED = "estimated"
    UNAVAILABLE = "unavailable"


class EventType(StrEnum):
    PIPELINE_QUEUED = "pipeline_queued"
    PIPELINE_STARTED = "pipeline_started"
    NODE_STARTED = "node_started"
    NODE_COMPLETED = "node_completed"
    NODE_FAILED = "node_failed"
    USAGE_UPDATED = "usage_updated"
    PIPELINE_COMPLETED = "pipeline_completed"
    PIPELINE_FAILED = "pipeline_failed"
    PIPELINE_CANCELLING = "pipeline_cancelling"
    PIPELINE_CANCELLED = "pipeline_cancelled"


class VersionedDefinition(DomainModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True, frozen=True)

    partition_id: str = Field(default="default", min_length=1)
    version: int = Field(default=1, ge=1)
    created_at: datetime = Field(default_factory=utc_now)
    created_by: str | None = None


class LLMConfigVersion(VersionedDefinition):
    llm_config_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    provider: LLMProvider
    model: str = Field(min_length=1)
    endpoint: str | None = None
    credential_ref: str | None = None
    temperature: float | None = Field(default=None, ge=0)
    max_tokens: int | None = Field(default=None, ge=1)
    timeout_seconds: float = Field(default=60, gt=0)
    parameters: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def reject_inline_credentials(self) -> LLMConfigVersion:
        """Secrets are runtime references, never versioned configuration values."""

        if self.endpoint:
            parsed = urlsplit(self.endpoint)
            if parsed.username is not None or parsed.password is not None:
                raise ValueError("endpoint da LLM não pode conter credenciais")
        sensitive_path = _find_sensitive_parameter(self.parameters)
        if sensitive_path:
            raise ValueError(
                "parameters da LLM não podem conter segredo ou credencial inline: "
                + sensitive_path
            )
        return self


class RetryPolicy(DomainModel):
    max_attempts: int = Field(default=1, ge=1, le=10)
    retry_on: set[Literal["invalid_json", "schema_validation_error", "provider_error"]] = Field(
        default_factory=lambda: {"invalid_json", "schema_validation_error"}
    )


class AgentVersion(VersionedDefinition):
    agent_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    description: str = ""
    system_prompt: str = Field(min_length=1)
    extra_prompts: list[str] = Field(default_factory=list)
    response_schema: dict[str, Any]
    retry_policy: RetryPolicy = Field(default_factory=RetryPolicy)


class NodeVersion(VersionedDefinition):
    node_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    agent_id: str = Field(min_length=1)
    agent_version: int = Field(ge=1)
    llm_config_id: str = Field(min_length=1)
    llm_config_version: int = Field(ge=1)
    input_policy: InputPolicy = InputPolicy.INCLUDE
    context_prompt: str | None = None
    constant_trigger: str | None = None
    timeout_seconds: float = Field(default=60, gt=0)


class RouteCondition(DomainModel):
    """Comparação simples sobre o estado, ex.: ``answer.approved == true``."""

    field: str = Field(min_length=1)
    equals: Any


class PipelineEdge(DomainModel):
    source: str = Field(min_length=1)
    target: str = Field(min_length=1)
    condition: RouteCondition | None = None


class PipelineLimits(DomainModel):
    max_iterations: int = Field(default=25, ge=1)
    max_duration_seconds: float = Field(default=600, gt=0)
    max_total_tokens: int | None = Field(default=None, ge=1)


class PipelineVersion(VersionedDefinition):
    pipeline_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    kind: PipelineKind
    nodes: list[NodeVersion] = Field(min_length=1)
    edges: list[PipelineEdge] = Field(default_factory=list)
    entry_nodes: list[str] = Field(min_length=1)
    finish_nodes: list[str] = Field(min_length=1)
    join_policies: dict[str, JoinPolicy] = Field(default_factory=dict)
    limits: PipelineLimits = Field(default_factory=PipelineLimits)

    @model_validator(mode="after")
    def validate_references(self) -> PipelineVersion:
        names = [node.name for node in self.nodes]
        if len(names) != len(set(names)):
            raise ValueError("Cada node da pipeline precisa ter um nome único")
        node_ids = [node.node_id for node in self.nodes]
        if len(node_ids) != len(set(node_ids)):
            raise ValueError("Cada node da pipeline precisa ter um node_id único")
        known = set(names)
        referenced = set(self.entry_nodes) | set(self.finish_nodes)
        referenced |= {edge.source for edge in self.edges}
        referenced |= {edge.target for edge in self.edges}
        unknown = referenced - known
        if unknown:
            raise ValueError(f"Nodes não registrados: {', '.join(sorted(unknown))}")
        unknown_joins = set(self.join_policies) - known
        if unknown_joins:
            raise ValueError(
                "Políticas de junção apontam para nodes não registrados: "
                + ", ".join(sorted(unknown_joins))
            )
        if self.kind is PipelineKind.SINGLE_NODE and (len(names) != 1 or self.edges):
            raise ValueError("Pipeline single_node deve conter um node e nenhuma edge")
        return self


class TokenUsage(DomainModel):
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    source: UsageSource = UsageSource.UNAVAILABLE

    @model_validator(mode="after")
    def normalize_total(self) -> TokenUsage:
        if not self.total_tokens:
            object.__setattr__(self, "total_tokens", self.input_tokens + self.output_tokens)
        return self

    def plus(self, other: TokenUsage) -> TokenUsage:
        if self.total_tokens == 0:
            source = other.source
        elif other.total_tokens == 0:
            source = self.source
        else:
            source = self.source if self.source == other.source else UsageSource.UNAVAILABLE
        return TokenUsage(
            input_tokens=self.input_tokens + other.input_tokens,
            output_tokens=self.output_tokens + other.output_tokens,
            total_tokens=self.total_tokens + other.total_tokens,
            source=source,
        )


class NodeExecution(DomainModel):
    node_execution_id: UUID = Field(default_factory=uuid4)
    pipeline_run_id: UUID | None = None
    execution_seq: int = Field(default=1, ge=1)
    visit_no: int = Field(default=1, ge=1)
    iteration_no: int = Field(default=1, ge=1)
    attempt: int = Field(default=1, ge=1)
    node: str
    node_version: int = Field(default=1, ge=1)
    agent: str
    agent_version: int = Field(default=1, ge=1)
    provider: str
    model: str
    prompt: list[dict[str, Any]] = Field(default_factory=list)
    user_input_included: bool
    raw_response: str | None = None
    answer: Any = None
    schema_errors: list[str] = Field(default_factory=list)
    usage: TokenUsage = Field(default_factory=TokenUsage)
    queued_at: datetime | None = None
    started_at: datetime
    first_token_at: datetime | None = None
    finished_at: datetime
    duration_ms: int = Field(ge=0)
    status: NodeStatus
    provider_request_id: str | None = None
    provider_model_version: str | None = None
    estimated_cost: Decimal | None = Field(default=None, ge=0)
    currency: str | None = None
    pricing_version: str | None = None
    error: str | None = None
    retry_reason: str | None = None
    retryable: bool = False


class PipelineRun(DomainModel):
    partition_id: str = "default"
    pipeline_run_id: UUID = Field(default_factory=uuid4)
    pipeline_id: str
    pipeline_version: int = Field(ge=1)
    run_number: int = Field(ge=1)
    requested_by: str | None = None
    original_input: Any
    snapshot: dict[str, Any] = Field(default_factory=dict)
    status: PipelineStatus = PipelineStatus.QUEUED
    current_nodes: list[str] = Field(default_factory=list)
    node_executions: list[NodeExecution] = Field(default_factory=list)
    usage: TokenUsage = Field(default_factory=TokenUsage)
    created_at: datetime = Field(default_factory=utc_now)
    started_at: datetime | None = None
    finished_at: datetime | None = None
    duration_ms: int | None = Field(default=None, ge=0)


class RunEvent(DomainModel):
    partition_id: str = "default"
    pipeline_run_id: UUID
    event_id: UUID = Field(default_factory=uuid4)
    event_seq: int = Field(ge=1)
    type: EventType
    occurred_at: datetime = Field(default_factory=utc_now)
    node_execution_id: UUID | None = None
    fence_token: int = Field(default=0, ge=0)
    payload: dict[str, Any] = Field(default_factory=dict)
