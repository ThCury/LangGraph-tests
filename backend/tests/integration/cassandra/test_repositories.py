from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.infrastructure.cassandra.models import NodeAttempt, PipelineRun, RunEvent
from app.infrastructure.cassandra.repositories.attempts import NodeAttemptRepository
from app.infrastructure.cassandra.repositories.events import EventRepository
from app.infrastructure.cassandra.repositories.reliability import IdempotencyRepository
from app.infrastructure.cassandra.repositories.runs import PipelineRunRepository

pytestmark = pytest.mark.integration


class Result(list):
    def one(self):
        return self[0] if self else None


class FakeSession:
    default_timeout = 30.0

    def __init__(self, results=None):
        self.results = list(results or [])
        self.calls = []

    def execute(self, query, parameters=None):
        self.calls.append((query, parameters))
        return self.results.pop(0) if self.results else Result()

    def prepare(self, query):
        return query

    def shutdown(self):
        pass


@pytest.mark.asyncio
async def test_run_creation_is_conditional_and_preserves_snapshot() -> None:
    session = FakeSession([Result([{"[applied]": True}])])
    repository = PipelineRunRepository(session, "agent_platform")
    run = PipelineRun(
        partition_id="default",
        pipeline_run_id=uuid4(),
        pipeline_id="caveman",
        pipeline_version=1,
        run_number=3,
        requested_by="test",
        input_payload={"prompt": "hello"},
        input_hash="abc",
        snapshot={"agent": "gruk@1"},
    )
    assert await repository.create(run) is True
    query, parameters = session.calls[0]
    assert "IF NOT EXISTS" in query
    assert "tenant_id" not in query
    assert '{"agent":"gruk@1"}' in parameters


@pytest.mark.asyncio
async def test_idempotency_returns_existing_run_for_same_hash() -> None:
    existing_id = uuid4()
    session = FakeSession(
        [Result([{"[applied]": False, "request_hash": "same", "pipeline_run_id": existing_id}])]
    )
    reservation = await IdempotencyRepository(session, "agent_platform").reserve(
        "default", "request-1", "same", uuid4()
    )
    assert reservation.created is False
    assert reservation.pipeline_run_id == existing_id


@pytest.mark.asyncio
async def test_idempotency_rejects_key_reuse_with_different_payload() -> None:
    session = FakeSession(
        [Result([{"[applied]": False, "request_hash": "old", "pipeline_run_id": uuid4()}])]
    )
    with pytest.raises(ValueError, match="different request"):
        await IdempotencyRepository(session, "agent_platform").reserve(
            "default", "request-1", "new", uuid4()
        )


@pytest.mark.asyncio
async def test_attempt_uses_sequence_bucket_and_optional_ttl() -> None:
    session = FakeSession()
    repository = NodeAttemptRepository(session, "agent_platform")
    attempt = NodeAttempt(
        partition_id="default",
        pipeline_run_id=uuid4(),
        node_execution_id=uuid4(),
        execution_seq=251,
        attempt_no=1,
        visit_no=1,
        iteration_no=1,
        node_id="gruk_node",
        node_version=1,
        agent_id="gruk",
        agent_version=1,
        llm_config_id="qwen",
        llm_config_version=1,
        provider="ollama",
        model="qwen3:8b",
        status="completed",
    )
    await repository.save(attempt, ttl_seconds=3600)
    query, parameters = session.calls[0]
    assert "USING TTL %s" in query
    assert parameters[2] == 1
    assert parameters[-1] == 3600


@pytest.mark.asyncio
async def test_event_cursor_can_resume_across_buckets() -> None:
    event = RunEvent(
        partition_id="default",
        pipeline_run_id=uuid4(),
        event_seq=251,
        event_id=uuid4(),
        event_type="node_completed",
        occurred_at=datetime.now(UTC),
        payload={"tokens": 12},
        fence_token=2,
    )
    cursor = EventRepository(FakeSession(), "agent_platform", bucket_size=250).cursor(event)
    assert cursor == f"1:251:{event.event_id}"
