from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from langchain_core.messages import AIMessage, message_to_dict

from app.api import api_router, register_application_error_handlers
from app.api.routes.events import _event_stream, parse_event_cursor
from app.application.commands import RunPipelineCommand
from app.application.configuration.catalog import Catalog, CatalogLoader
from app.application.memory import InMemoryCommandPublisher, InMemoryRunStore
from app.application.models import AttemptRecord
from app.application.services import ExecutionService
from app.core.settings import Settings
from app.domain import (
    AgentVersion,
    LLMConfigVersion,
    NodeExecution,
    NodeStatus,
    NodeVersion,
    PipelineEdge,
    PipelineKind,
    PipelineLimits,
    PipelineStatus,
    PipelineVersion,
    RetryPolicy,
    RouteCondition,
    TokenUsage,
    UsageSource,
)
from app.orchestrator.fake_chat_model import FakeChatModel
from app.worker import PipelineWorker
from app.worker.reliability import RetryingCommandHandler


@pytest.fixture
def api_stack():
    config_dir = Path(__file__).resolve().parents[3] / "config"
    catalog = CatalogLoader(config_dir, partition_id="default").load()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    app = FastAPI()
    app.state.execution_service = service
    app.state.settings = Settings(_env_file=None)
    app.include_router(api_router)
    register_application_error_handlers(app)
    return TestClient(app), service, store, publisher


def _body(prompt: str = "ola") -> dict:
    return {
        "partition_id": "default",
        "pipeline_id": "caveman_pipeline",
        "pipeline_version": 1,
        "input": {"prompt": prompt},
    }


def test_pipeline_and_run_contracts_are_consumable_by_frontend(api_stack) -> None:
    client, _, _, publisher = api_stack

    pipelines = client.get("/api/pipelines", params={"partition_id": "default"})
    assert pipelines.status_code == 200
    pipeline = next(
        item
        for item in pipelines.json()["items"]
        if item["pipeline_id"] == "caveman_pipeline"
    )
    assert pipeline["pipeline_id"] == "caveman_pipeline"
    assert pipeline["nodes"][0]["model"] == "qwen3:8b"

    created = client.post(
        "/api/runs",
        headers={"Idempotency-Key": "contract-1"},
        json=_body(),
    )
    assert created.status_code == 202
    run = created.json()
    assert run["status"] == "queued"
    assert run["usage"] == {
        "input_tokens": 0,
        "output_tokens": 0,
        "total_tokens": 0,
        "source": "unavailable",
    }
    assert len(publisher.commands) == 1

    run_id = run["pipeline_run_id"]
    detail = client.get(
        f"/api/runs/{run_id}", params={"partition_id": "default"}
    )
    assert detail.status_code == 200
    assert detail.json()["nodes"][0]["agent_id"] == "gruk"

    attempts = client.get(
        f"/api/runs/{run_id}/nodes", params={"partition_id": "default"}
    )
    assert attempts.status_code == 200
    assert attempts.json() == {"items": []}


def test_idempotency_republishes_queued_without_duplicating_run(api_stack) -> None:
    client, _, _, publisher = api_stack
    headers = {"Idempotency-Key": "same-key"}
    first = client.post("/api/runs", headers=headers, json=_body("uga"))
    second = client.post("/api/runs", headers=headers, json=_body("uga"))

    assert first.status_code == second.status_code == 202
    assert first.json()["pipeline_run_id"] == second.json()["pipeline_run_id"]
    assert len(publisher.commands) == 2

    conflict = client.post("/api/runs", headers=headers, json=_body("outro"))
    assert conflict.status_code == 409

    history = client.get(
        "/api/runs",
        params={"partition_id": "default", "pipeline_id": "caveman_pipeline"},
    )
    assert len(history.json()["items"]) == 1


def test_cancel_is_idempotent_and_audited(api_stack) -> None:
    client, _, _, _ = api_stack
    created = client.post(
        "/api/runs",
        headers={"Idempotency-Key": "cancel-1"},
        json=_body(),
    ).json()
    run_id = created["pipeline_run_id"]

    first = client.post(
        f"/api/runs/{run_id}/cancel", params={"partition_id": "default"}
    )
    second = client.post(
        f"/api/runs/{run_id}/cancel", params={"partition_id": "default"}
    )
    assert first.status_code == second.status_code == 200
    assert first.json()["status"] == second.json()["status"] == "cancelling"

def test_partition_boundary_and_page_cursor(api_stack) -> None:
    client, _, _, _ = api_stack
    denied = client.get("/api/pipelines", params={"partition_id": "other"})
    assert denied.status_code == 400

    for index in range(3):
        response = client.post(
            "/api/runs",
            headers={"Idempotency-Key": f"page-{index}"},
            json=_body(str(index)),
        )
        assert response.status_code == 202
    first = client.get(
        "/api/runs",
        params={
            "partition_id": "default",
            "pipeline_id": "caveman_pipeline",
            "page_size": 1,
        },
    ).json()
    assert len(first["items"]) == 1
    assert first["next_cursor"]
    inserted = client.post(
        "/api/runs",
        headers={"Idempotency-Key": "page-inserted"},
        json=_body("inserted"),
    ).json()
    second = client.get(
        "/api/runs",
        params={
            "partition_id": "default",
            "pipeline_id": "caveman_pipeline",
            "page_size": 1,
            "cursor": first["next_cursor"],
        },
    ).json()
    assert len(second["items"]) == 1
    assert first["items"][0]["pipeline_run_id"] != second["items"][0]["pipeline_run_id"]
    assert second["items"][0]["pipeline_run_id"] != inserted["pipeline_run_id"]


def test_sse_cursor_supports_resume_format() -> None:
    assert parse_event_cursor(None) == 0
    assert parse_event_cursor("7") == 7
    assert parse_event_cursor("0:8:53d7a5d5-668c-4d5d-9faa-ae66493baf17") == 8
    with pytest.raises(ValueError, match="Cursor SSE invalido"):
        parse_event_cursor("not-a-cursor")


@pytest.mark.asyncio
async def test_sse_closes_after_terminal_high_water(api_stack) -> None:
    _, service, store, _ = api_stack
    run = await service.start_run(
        partition_id="default",
        pipeline_id="caveman_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="terminal-sse-1",
        requested_by="test",
    )
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "completed",
        fence_token=0,
    )
    await store.append_event(
        "default",
        run.pipeline_run_id,
        "pipeline_completed",
        {"usage": TokenUsage().model_dump(mode="json")},
        0,
    )

    class ConnectedRequest:
        async def is_disconnected(self) -> bool:
            return False

    chunks = [
        chunk
        async for chunk in _event_stream(
            ConnectedRequest(),
            service,
            "default",
            run.pipeline_run_id,
            0,
            poll_seconds=0.01,
            heartbeat_seconds=1,
            bucket_size=1000,
        )
    ]
    assert any("event: pipeline_completed" in chunk for chunk in chunks)


@pytest.mark.asyncio
async def test_sse_terminal_detection_paginates_long_timeline(api_stack) -> None:
    _, service, store, _ = api_stack
    run = await service.start_run(
        partition_id="default",
        pipeline_id="caveman_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="terminal-sse-long-1",
        requested_by="test",
    )
    for index in range(500):
        await store.append_event(
            "default",
            run.pipeline_run_id,
            "diagnostic",
            {"index": index},
            0,
        )
    terminal = await store.append_event(
        "default",
        run.pipeline_run_id,
        "pipeline_completed",
        {"usage": TokenUsage().model_dump(mode="json")},
        0,
    )
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "completed",
        fence_token=0,
    )

    class ConnectedRequest:
        async def is_disconnected(self) -> bool:
            return False

    chunks = [
        chunk
        async for chunk in _event_stream(
            ConnectedRequest(),
            service,
            "default",
            run.pipeline_run_id,
            terminal.event_seq,
            poll_seconds=0.01,
            heartbeat_seconds=1,
            bucket_size=1000,
        )
    ]
    assert chunks == []


@pytest.mark.asyncio
async def test_run_error_has_stable_object_shape(api_stack) -> None:
    client, _, store, _ = api_stack
    created = client.post(
        "/api/runs",
        headers={"Idempotency-Key": "error-shape-1"},
        json=_body(),
    ).json()
    run_id = created["pipeline_run_id"]

    assert await store.transition_run(
        "default",
        UUID(run_id),
        "queued",
        "failed",
        error={"type": "ProviderError", "message": "indisponivel", "code": 503},
        fence_token=0,
    )
    payload = client.get(
        f"/api/runs/{run_id}", params={"partition_id": "default"}
    ).json()
    assert payload["error"] == {
        "type": "ProviderError",
        "message": "indisponivel",
        "details": {"code": 503},
    }


@pytest.mark.asyncio
async def test_worker_persists_started_before_result_and_token_usage() -> None:
    catalog = _fake_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="worker-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="test-worker",
    )
    await worker.handle(publisher.commands[0])

    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status.value == "completed"
    assert finished.usage.total_tokens == 15
    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert len(attempts) == 1
    assert attempts[0].answer == {"answer": "uga"}

    events = await store.list_events_after("default", run.pipeline_run_id, 0)
    types = [event.type for event in events]
    assert types.index("node_started") < types.index("node_completed")
    assert types[-1] == "pipeline_completed"
    checkpoint = await store.latest_checkpoint("default", run.pipeline_run_id)
    assert checkpoint is not None
    assert checkpoint["state"]["terminal"] is True

    # Redelivery terminal e um no-op: nao repete LLM, attempt nem tokens.
    await worker.handle(publisher.commands[0])
    assert len(await store.list_attempts("default", run.pipeline_run_id)) == 1


@pytest.mark.asyncio
async def test_pipeline_started_is_not_duplicated_after_cas_gap() -> None:
    class FailStartCasOnceStore(InMemoryRunStore):
        failed_once = False

        async def transition_run(self, *args, **kwargs):
            if (
                not self.failed_once
                and len(args) >= 4
                and args[2:4] == ("queued", "running")
            ):
                self.failed_once = True
                return False
            return await super().transition_run(*args, **kwargs)

    catalog = _fake_catalog()
    store = FailStartCasOnceStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="start-gap-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="start-gap-worker",
    )

    await worker.handle(publisher.commands[0])
    queued = await store.get_run("default", run.pipeline_run_id)
    assert queued is not None and queued.status is PipelineStatus.QUEUED
    await worker.handle(publisher.commands[0])

    events = await store.list_events_after("default", run.pipeline_run_id, 0)
    assert [event.type for event in events].count("pipeline_started") == 1


@pytest.mark.asyncio
async def test_cancel_wins_before_terminal_cas_without_false_completed_event() -> None:
    class CancelWinsStore(InMemoryRunStore):
        injected = False

        async def transition_run(self, *args, **kwargs):
            if (
                not self.injected
                and len(args) >= 4
                and args[2:4] == ("running", "completed")
            ):
                self.injected = True
                await self.request_cancel(
                    args[0], args[1], datetime.now(UTC), "concurrent-test"
                )
                return False
            return await super().transition_run(*args, **kwargs)

    catalog = _fake_catalog()
    store = CancelWinsStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="terminal-cancel-race-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="terminal-cancel-race-worker",
    )
    await worker.handle(publisher.commands[0])

    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None and finished.status is PipelineStatus.CANCELLED
    events = await store.list_events_after("default", run.pipeline_run_id, 0)
    terminals = [
        event.type
        for event in events
        if event.type in {
            "pipeline_completed",
            "pipeline_failed",
            "pipeline_cancelled",
        }
    ]
    assert terminals == ["pipeline_cancelled"]


@pytest.mark.asyncio
async def test_terminal_redelivery_repairs_event_after_status_cas_crash() -> None:
    class FailTerminalEventOnceStore(InMemoryRunStore):
        failed_once = False

        async def append_event(self, *args, **kwargs):
            if not self.failed_once and len(args) >= 3 and args[2] == "pipeline_completed":
                self.failed_once = True
                raise ConnectionError("Cassandra caiu apos o CAS terminal")
            return await super().append_event(*args, **kwargs)

    catalog = _fake_catalog()
    store = FailTerminalEventOnceStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="terminal-repair-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="terminal-repair-worker",
    )

    with pytest.raises(ConnectionError):
        await worker.handle(publisher.commands[0])
    projected = await store.get_run("default", run.pipeline_run_id)
    assert projected is not None and projected.status is PipelineStatus.COMPLETED

    await worker.handle(publisher.commands[0])
    events = await store.list_events_after("default", run.pipeline_run_id, 0)
    assert [event.type for event in events].count("pipeline_completed") == 1
    checkpoint = await store.latest_checkpoint("default", run.pipeline_run_id)
    assert checkpoint is not None
    assert checkpoint["state"]["status"] == "completed"


@pytest.mark.asyncio
async def test_worker_resumes_checkpoint_at_next_node_without_repeating_completed_node() -> None:
    catalog = _fake_chain_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_chain",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="resume-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    execution = NodeExecution(
        node_execution_id=uuid4(),
        pipeline_run_id=run.pipeline_run_id,
        execution_seq=1,
        visit_no=1,
        iteration_no=1,
        attempt=1,
        node="first_node",
        node_version=1,
        agent="Fake agent",
        agent_version=1,
        provider="fake",
        model="fake-model",
        prompt=[],
        user_input_included=True,
        raw_response='{"answer":"primeiro"}',
        answer={"answer": "primeiro"},
        usage=TokenUsage(
            input_tokens=10,
            output_tokens=5,
            total_tokens=15,
            source=UsageSource.PROVIDER,
        ),
        started_at=started_at,
        finished_at=started_at,
        duration_ms=0,
        status=NodeStatus.COMPLETED,
    )
    await store.save_attempt(
        AttemptRecord(
            partition_id="default",
            pipeline_run_id=run.pipeline_run_id,
            node_execution_id=execution.node_execution_id,
            execution_seq=1,
            attempt=1,
            visit=1,
            iteration=1,
            node="first_node",
            node_id="first",
            node_version=1,
            agent="Fake agent",
            agent_id="fake_agent",
            agent_version=1,
            llm_config_id="fake",
            llm_config_version=1,
            provider="fake",
            model="fake-model",
            status="completed",
            answer={"answer": "primeiro"},
            usage=execution.usage,
            started_at=started_at,
            finished_at=started_at,
            duration_ms=0,
        ),
        fence_token=lease.fence_token,
    )
    await store.save_checkpoint(
        "default",
        run.pipeline_run_id,
        1,
        {
            "schema_version": 1,
            "terminal": False,
            "graph_complete": False,
            "messages": [],
            "responses": [execution.model_dump(mode="json")],
            "usage": execution.usage.model_dump(mode="json"),
            "node_visits": {"first_node": 1},
            "failed": False,
            "cancelled": False,
            "pipeline_started_at": started_at.isoformat(),
        },
        {"second_node"},
        lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="recovery-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert [item.node_id for item in attempts] == ["first", "second"]
    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status.value == "completed"
    assert finished.usage.total_tokens == 30


@pytest.mark.asyncio
async def test_worker_recovers_attempt_saved_before_checkpoint_without_provider_replay(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    catalog = _fake_chain_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_chain",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="attempt-before-checkpoint-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    first = _completed_execution(
        run.pipeline_run_id,
        execution_seq=1,
        node="first_node",
        answer="primeiro",
        started_at=started_at,
    )
    await store.save_attempt(
        _persisted_attempt(run.pipeline_run_id, first, node_id="first"),
        fence_token=lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    calls = 0
    original_generate = FakeChatModel._generate

    def counted_generate(self, messages, *args, **kwargs):
        nonlocal calls
        calls += 1
        return original_generate(self, messages, *args, **kwargs)

    monkeypatch.setattr(FakeChatModel, "_generate", counted_generate)
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="attempt-recovery-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert [item.node_id for item in attempts] == ["first", "second"]
    assert calls == 1


@pytest.mark.asyncio
async def test_retry_recovery_uses_latest_completed_attempt_in_visit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    catalog = _fake_chain_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_chain",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="retry-recovery-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    completed = _completed_execution(
        run.pipeline_run_id,
        execution_seq=1,
        node="first_node",
        answer="corrigido",
        started_at=started_at,
    ).model_copy(update={"attempt": 2})
    invalid = completed.model_copy(
        update={
            "node_execution_id": uuid4(),
            "attempt": 1,
            "status": NodeStatus.INVALID_RESPONSE,
            "answer": None,
            "error": "schema invalido",
            "retry_reason": "schema_validation",
            "retryable": True,
        }
    )
    for execution in (invalid, completed):
        await store.save_attempt(
            _persisted_attempt(run.pipeline_run_id, execution, node_id="first"),
            fence_token=lease.fence_token,
        )
    usage = invalid.usage.plus(completed.usage)
    await store.save_checkpoint(
        "default",
        run.pipeline_run_id,
        1,
        {
            "schema_version": 1,
            "terminal": False,
            "graph_complete": False,
            "messages": [
                message_to_dict(AIMessage(content='{"answer":"corrigido"}'))
            ],
            "responses": [completed.model_dump(mode="json")],
            "usage": usage.model_dump(mode="json"),
            "node_visits": {"first_node": 1},
            "failed": False,
            "cancelled": False,
            "pipeline_started_at": started_at.isoformat(),
        },
        {"second_node"},
        lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    calls = 0
    original_generate = FakeChatModel._generate

    def counted_generate(self, messages, *args, **kwargs):
        nonlocal calls
        calls += 1
        return original_generate(self, messages, *args, **kwargs)

    monkeypatch.setattr(FakeChatModel, "_generate", counted_generate)
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="retry-recovery-worker",
    )
    await worker.handle(publisher.commands[0])

    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status is PipelineStatus.COMPLETED
    assert finished.usage.total_tokens == 45
    assert calls == 1


@pytest.mark.asyncio
async def test_retry_recovery_continues_at_next_attempt_with_corrective_prompt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    catalog = _fake_retry_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_retry",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="retry-after-crash-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    invalid = _completed_execution(
        run.pipeline_run_id,
        execution_seq=1,
        node="fake_node",
        answer="ignorado",
        started_at=started_at,
    ).model_copy(
        update={
            "status": NodeStatus.INVALID_RESPONSE,
            "answer": None,
            "raw_response": "nao-e-json",
            "schema_errors": ["JSON invalido"],
            "error": "resposta invalida",
            "retry_reason": "invalid_json",
            "retryable": True,
        }
    )
    await store.save_attempt(
        _persisted_attempt(run.pipeline_run_id, invalid, node_id="fake_node"),
        fence_token=lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    prompts: list[list[str]] = []
    original_generate = FakeChatModel._generate

    def capture_generate(self, messages, *args, **kwargs):
        prompts.append([str(message.content) for message in messages])
        return original_generate(self, messages, *args, **kwargs)

    monkeypatch.setattr(FakeChatModel, "_generate", capture_generate)
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="retry-after-crash-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert [item.attempt for item in attempts] == [1, 2]
    assert len(prompts) == 1
    assert any("nao-e-json" in content for content in prompts[0])
    assert any("JSON invalido" in content for content in prompts[0])
    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status is PipelineStatus.COMPLETED
    assert finished.usage.total_tokens == 30


@pytest.mark.asyncio
async def test_checkpoint_router_matches_context_condition_on_resume() -> None:
    catalog = _fake_conditional_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_conditional",
        pipeline_version=1,
        input_value={"prompt": "teste", "context": {"flag": True}},
        idempotency_key="context-route-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    root = _completed_execution(
        run.pipeline_run_id,
        execution_seq=1,
        node="root_node",
        answer="raiz",
        started_at=started_at,
    )
    await store.save_attempt(
        _persisted_attempt(run.pipeline_run_id, root, node_id="root"),
        fence_token=lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="context-route-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert [item.node_id for item in attempts] == ["root", "yes"]


@pytest.mark.asyncio
async def test_worker_waits_for_all_fanout_branches_before_advancing_checkpoint() -> None:
    catalog = _fake_fanout_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_fanout",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="fanout-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="fanout-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert {item.node_id for item in attempts} == {"root", "left", "right"}
    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status.value == "completed"
    assert finished.usage.total_tokens == 45


@pytest.mark.asyncio
async def test_worker_resumes_only_remaining_fanout_branch_with_base_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    catalog = _fake_fanout_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_fanout",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="fanout-crash-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    root = _completed_execution(
        run.pipeline_run_id,
        execution_seq=1,
        node="root_node",
        answer="raiz",
        started_at=started_at,
    )
    left = _completed_execution(
        run.pipeline_run_id,
        execution_seq=2,
        node="left_node",
        answer="esquerda",
        started_at=started_at,
    )
    await store.save_attempt(
        _persisted_attempt(run.pipeline_run_id, root, node_id="root"),
        fence_token=lease.fence_token,
    )
    await store.save_attempt(
        _persisted_attempt(run.pipeline_run_id, left, node_id="left"),
        fence_token=lease.fence_token,
    )
    usage = root.usage.plus(left.usage)
    await store.save_checkpoint(
        "default",
        run.pipeline_run_id,
        1,
        {
            "schema_version": 1,
            "terminal": False,
            "graph_complete": False,
            "messages": [message_to_dict(AIMessage(content='{"answer":"raiz"}'))],
            "pending_superstep_messages": {
                "left_node": message_to_dict(
                    AIMessage(content='{"answer":"esquerda"}')
                )
            },
            "responses": [
                root.model_dump(mode="json"),
                left.model_dump(mode="json"),
            ],
            "usage": usage.model_dump(mode="json"),
            "node_visits": {"root_node": 1, "left_node": 1},
            "failed": False,
            "cancelled": False,
            "expected_superstep_nodes": ["left_node", "right_node"],
            "completed_superstep_nodes": ["left_node"],
            "pending_next_nodes": [],
            "pipeline_started_at": started_at.isoformat(),
        },
        {"right_node"},
        lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    prompts: list[list[str]] = []
    original_generate = FakeChatModel._generate

    def counted_generate(self, messages, *args, **kwargs):
        prompts.append([str(message.content) for message in messages])
        return original_generate(self, messages, *args, **kwargs)

    monkeypatch.setattr(FakeChatModel, "_generate", counted_generate)
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="fanout-recovery-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert [item.node_id for item in attempts] == ["root", "left", "right"]
    assert len(prompts) == 1
    assert any("raiz" in content for content in prompts[0])
    assert all("esquerda" not in content for content in prompts[0])


@pytest.mark.asyncio
async def test_parallel_fanout_enforces_aggregate_superstep_token_budget() -> None:
    catalog = _fake_parallel_catalog(max_total_tokens=20)
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_parallel",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="parallel-budget-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="parallel-budget-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert len(attempts) == 2
    assert all(item.usage.total_tokens == 15 for item in attempts)
    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status is PipelineStatus.FAILED
    assert finished.usage.total_tokens == 30
    events = await store.list_events_after("default", run.pipeline_run_id, 0)
    assert [event.type for event in events].count("pipeline_limit_exceeded") == 1


@pytest.mark.asyncio
async def test_all_join_arrivals_survive_partial_fanout_checkpoint() -> None:
    catalog = _fake_join_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_join",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="join-crash-1",
        requested_by="test",
    )
    lease = await store.acquire_lease("default", run.pipeline_run_id, "crashed", 3)
    assert lease is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, lease.fence_token)
    started_at = datetime.now(UTC)
    assert await store.transition_run(
        "default",
        run.pipeline_run_id,
        "queued",
        "running",
        started_at=started_at,
        fence_token=lease.fence_token,
    )
    root = _completed_execution(
        run.pipeline_run_id,
        execution_seq=1,
        node="root_node",
        answer="raiz",
        started_at=started_at,
    )
    left = _completed_execution(
        run.pipeline_run_id,
        execution_seq=2,
        node="left_node",
        answer="esquerda",
        started_at=started_at,
    )
    for execution, node_id in ((root, "root"), (left, "left")):
        await store.save_attempt(
            _persisted_attempt(run.pipeline_run_id, execution, node_id=node_id),
            fence_token=lease.fence_token,
        )
    usage = root.usage.plus(left.usage)
    await store.save_checkpoint(
        "default",
        run.pipeline_run_id,
        1,
        {
            "schema_version": 1,
            "terminal": False,
            "graph_complete": False,
            "messages": [message_to_dict(AIMessage(content='{"answer":"raiz"}'))],
            "pending_superstep_messages": {
                "left_node": message_to_dict(
                    AIMessage(content='{"answer":"esquerda"}')
                )
            },
            "responses": [
                root.model_dump(mode="json"),
                left.model_dump(mode="json"),
            ],
            "usage": usage.model_dump(mode="json"),
            "node_visits": {"root_node": 1, "left_node": 1},
            "failed": False,
            "cancelled": False,
            "expected_superstep_nodes": ["left_node", "right_node"],
            "completed_superstep_nodes": ["left_node"],
            "pending_next_nodes": [],
            "join_arrivals": {"join_node": ["left_node"]},
            "pipeline_started_at": started_at.isoformat(),
        },
        {"right_node"},
        lease.fence_token,
    )
    assert await store.release_lease("default", run.pipeline_run_id, lease)

    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="join-recovery-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    by_node = {item.node_id: item for item in attempts}
    assert set(by_node) == {"root", "left", "right", "mid", "join"}
    assert by_node["join"].execution_seq > by_node["mid"].execution_seq
    assert len([item for item in attempts if item.node_id == "join"]) == 1


@pytest.mark.asyncio
async def test_any_join_latch_prevents_late_branch_from_repeating_join() -> None:
    catalog = _fake_any_join_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_any_join",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="any-join-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="any-join-worker",
    )
    await worker.handle(publisher.commands[0])

    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert {item.node_id for item in attempts} == {
        "root",
        "fast",
        "slow",
        "mid",
        "join",
    }
    assert len([item for item in attempts if item.node_id == "join"]) == 1


@pytest.mark.asyncio
async def test_cycle_iteration_limit_fails_and_emits_limit_event() -> None:
    catalog = _fake_cycle_catalog()
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_cycle",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="cycle-limit-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="cycle-limit-worker",
    )
    await worker.handle(publisher.commands[0])

    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None and finished.status is PipelineStatus.FAILED
    events = await store.list_events_after("default", run.pipeline_run_id, 0)
    limit_events = [
        event
        for event in events
        if event.type == "pipeline_limit_exceeded"
        and event.data.get("kind") == "max_iterations"
    ]
    assert len(limit_events) == 1


@pytest.mark.asyncio
async def test_transient_store_failure_is_retried_before_delivery_fails() -> None:
    calls = 0
    sleeps: list[float] = []

    async def transient_handler(_command) -> None:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ConnectionError("Cassandra temporariamente indisponivel")

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    handler = RetryingCommandHandler(
        transient_handler,
        delays=(0.1, 0.2, 0.3),
        sleep=record_sleep,
    )
    command = RunPipelineCommand(
        partition_id="default",
        pipeline_run_id=uuid4(),
        pipeline_id="fake_pipeline",
        pipeline_version=1,
    )
    await handler(command)

    assert calls == 3
    assert sleeps == [0.1, 0.2]


@pytest.mark.asyncio
async def test_worker_fails_pipeline_when_total_token_limit_is_exceeded() -> None:
    catalog = _fake_catalog()
    pipeline = next(iter(catalog.pipelines.values())).model_copy(
        update={
            "limits": PipelineLimits(
                max_iterations=1,
                max_duration_seconds=10,
                max_total_tokens=5,
            )
        }
    )
    catalog = Catalog(
        llms=catalog.llms,
        agents=catalog.agents,
        nodes=catalog.nodes,
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )
    store = InMemoryRunStore()
    publisher = InMemoryCommandPublisher()
    service = ExecutionService(catalog, store, publisher)
    run = await service.start_run(
        partition_id="default",
        pipeline_id="fake_pipeline",
        pipeline_version=1,
        input_value={"prompt": "teste"},
        idempotency_key="limit-1",
        requested_by="test",
    )
    worker = PipelineWorker(
        catalog,
        store,
        Settings(_env_file=None, worker_heartbeat_seconds=1, worker_lease_seconds=3),
        worker_id="limit-worker",
    )
    await worker.handle(publisher.commands[0])

    finished = await store.get_run("default", run.pipeline_run_id)
    assert finished is not None
    assert finished.status.value == "failed"
    attempts = await store.list_attempts("default", run.pipeline_run_id)
    assert attempts[0].status == "failed"
    assert "Limite total de tokens" in str(attempts[0].error)


def _fake_catalog() -> Catalog:
    llm = LLMConfigVersion(
        partition_id="default",
        llm_config_id="fake",
        version=1,
        name="Fake",
        provider="fake",
        model="fake-model",
        parameters={
            "responses": ['{"answer":"uga"}'],
            "input_tokens": 10,
            "output_tokens": 5,
        },
    )
    agent = AgentVersion(
        partition_id="default",
        agent_id="fake_agent",
        version=1,
        name="Fake agent",
        system_prompt="Responda JSON.",
        response_schema={
            "type": "object",
            "properties": {"answer": {"type": "string"}},
            "required": ["answer"],
            "additionalProperties": False,
        },
    )
    node = NodeVersion(
        partition_id="default",
        node_id="fake_node",
        version=1,
        name="fake_node",
        agent_id=agent.agent_id,
        agent_version=agent.version,
        llm_config_id=llm.llm_config_id,
        llm_config_version=llm.version,
    )
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_pipeline",
        version=1,
        name="Fake pipeline",
        kind=PipelineKind.SINGLE_NODE,
        nodes=[node],
        entry_nodes=[node.name],
        finish_nodes=[node.name],
        limits=PipelineLimits(max_iterations=1, max_duration_seconds=10),
    )
    return Catalog(
        llms={(llm.llm_config_id, llm.version): llm},
        agents={(agent.agent_id, agent.version): agent},
        nodes={(node.node_id, node.version): node},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_retry_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values())).model_copy(
        update={"parameters": {"responses": ['{"answer":"corrigido"}']}}
    )
    agent = next(iter(base.agents.values())).model_copy(
        update={
            "retry_policy": RetryPolicy(
                max_attempts=2,
                retry_on={"invalid_json", "schema_validation_error"},
            )
        }
    )
    node = next(iter(base.nodes.values())).model_copy(
        update={
            "agent_id": agent.agent_id,
            "agent_version": agent.version,
            "llm_config_id": llm.llm_config_id,
            "llm_config_version": llm.version,
        }
    )
    pipeline = next(iter(base.pipelines.values())).model_copy(
        update={
            "pipeline_id": "fake_retry",
            "name": "Fake retry pipeline",
            "nodes": [node],
        }
    )
    return Catalog(
        llms={(llm.llm_config_id, llm.version): llm},
        agents={(agent.agent_id, agent.version): agent},
        nodes={(node.node_id, node.version): node},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_chain_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))
    first = NodeVersion(
        partition_id="default",
        node_id="first",
        version=1,
        name="first_node",
        agent_id=agent.agent_id,
        agent_version=agent.version,
        llm_config_id=llm.llm_config_id,
        llm_config_version=llm.version,
    )
    second = first.model_copy(update={"node_id": "second", "name": "second_node"})
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_chain",
        version=1,
        name="Fake chain",
        kind=PipelineKind.CHAIN,
        nodes=[first, second],
        edges=[PipelineEdge(source="first_node", target="second_node")],
        entry_nodes=["first_node"],
        finish_nodes=["second_node"],
        limits=PipelineLimits(max_iterations=10, max_duration_seconds=10),
    )
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(first.node_id, 1): first, (second.node_id, 1): second},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_fanout_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))

    def node(node_id: str) -> NodeVersion:
        return NodeVersion(
            partition_id="default",
            node_id=node_id,
            version=1,
            name=f"{node_id}_node",
            agent_id=agent.agent_id,
            agent_version=agent.version,
            llm_config_id=llm.llm_config_id,
            llm_config_version=llm.version,
        )

    root = node("root")
    left = node("left")
    right = node("right")
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_fanout",
        version=1,
        name="Fake fanout",
        kind=PipelineKind.GRAPH,
        nodes=[root, left, right],
        edges=[
            PipelineEdge(source=root.name, target=left.name),
            PipelineEdge(source=root.name, target=right.name),
        ],
        entry_nodes=[root.name],
        finish_nodes=[left.name, right.name],
        limits=PipelineLimits(max_iterations=10, max_duration_seconds=10),
    )
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(item.node_id, 1): item for item in (root, left, right)},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_parallel_catalog(*, max_total_tokens: int) -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))

    def node(node_id: str) -> NodeVersion:
        return NodeVersion(
            partition_id="default",
            node_id=node_id,
            version=1,
            name=f"{node_id}_node",
            agent_id=agent.agent_id,
            agent_version=agent.version,
            llm_config_id=llm.llm_config_id,
            llm_config_version=llm.version,
        )

    left = node("left")
    right = node("right")
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_parallel",
        version=1,
        name="Fake parallel",
        kind=PipelineKind.GRAPH,
        nodes=[left, right],
        entry_nodes=[left.name, right.name],
        finish_nodes=[left.name, right.name],
        limits=PipelineLimits(
            max_iterations=10,
            max_duration_seconds=10,
            max_total_tokens=max_total_tokens,
        ),
    )
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(item.node_id, 1): item for item in (left, right)},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_join_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))

    def node(node_id: str) -> NodeVersion:
        return NodeVersion(
            partition_id="default",
            node_id=node_id,
            version=1,
            name=f"{node_id}_node",
            agent_id=agent.agent_id,
            agent_version=agent.version,
            llm_config_id=llm.llm_config_id,
            llm_config_version=llm.version,
        )

    root, left, right, mid, join = (
        node(name) for name in ("root", "left", "right", "mid", "join")
    )
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_join",
        version=1,
        name="Fake all join",
        kind=PipelineKind.GRAPH,
        nodes=[root, left, right, mid, join],
        edges=[
            PipelineEdge(source=root.name, target=left.name),
            PipelineEdge(source=root.name, target=right.name),
            PipelineEdge(source=right.name, target=mid.name),
            PipelineEdge(source=left.name, target=join.name),
            PipelineEdge(source=mid.name, target=join.name),
        ],
        entry_nodes=[root.name],
        finish_nodes=[join.name],
        join_policies={join.name: "all"},
        limits=PipelineLimits(max_iterations=10, max_duration_seconds=10),
    )
    nodes = (root, left, right, mid, join)
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(item.node_id, 1): item for item in nodes},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_any_join_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))

    def node(node_id: str) -> NodeVersion:
        return NodeVersion(
            partition_id="default",
            node_id=node_id,
            version=1,
            name=f"{node_id}_node",
            agent_id=agent.agent_id,
            agent_version=agent.version,
            llm_config_id=llm.llm_config_id,
            llm_config_version=llm.version,
        )

    root, fast, slow, mid, join = (
        node(name) for name in ("root", "fast", "slow", "mid", "join")
    )
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_any_join",
        version=1,
        name="Fake any join",
        kind=PipelineKind.GRAPH,
        nodes=[root, fast, slow, mid, join],
        edges=[
            PipelineEdge(source=root.name, target=fast.name),
            PipelineEdge(source=root.name, target=slow.name),
            PipelineEdge(source=slow.name, target=mid.name),
            PipelineEdge(source=fast.name, target=join.name),
            PipelineEdge(source=mid.name, target=join.name),
        ],
        entry_nodes=[root.name],
        finish_nodes=[join.name],
        join_policies={join.name: "any"},
        limits=PipelineLimits(max_iterations=10, max_duration_seconds=10),
    )
    nodes = (root, fast, slow, mid, join)
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(item.node_id, 1): item for item in nodes},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_conditional_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))

    def node(node_id: str) -> NodeVersion:
        return NodeVersion(
            partition_id="default",
            node_id=node_id,
            version=1,
            name=f"{node_id}_node",
            agent_id=agent.agent_id,
            agent_version=agent.version,
            llm_config_id=llm.llm_config_id,
            llm_config_version=llm.version,
        )

    root, yes, no = (node(name) for name in ("root", "yes", "no"))
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_conditional",
        version=1,
        name="Fake conditional",
        kind=PipelineKind.GRAPH,
        nodes=[root, yes, no],
        edges=[
            PipelineEdge(
                source=root.name,
                target=yes.name,
                condition=RouteCondition(field="context.flag", equals=True),
            ),
            PipelineEdge(source=root.name, target=no.name),
        ],
        entry_nodes=[root.name],
        finish_nodes=[yes.name, no.name],
        limits=PipelineLimits(max_iterations=10, max_duration_seconds=10),
    )
    nodes = (root, yes, no)
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(item.node_id, 1): item for item in nodes},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _fake_cycle_catalog() -> Catalog:
    base = _fake_catalog()
    llm = next(iter(base.llms.values()))
    agent = next(iter(base.agents.values()))
    node = NodeVersion(
        partition_id="default",
        node_id="cycle",
        version=1,
        name="cycle_node",
        agent_id=agent.agent_id,
        agent_version=agent.version,
        llm_config_id=llm.llm_config_id,
        llm_config_version=llm.version,
    )
    pipeline = PipelineVersion(
        partition_id="default",
        pipeline_id="fake_cycle",
        version=1,
        name="Fake cycle",
        kind=PipelineKind.GRAPH,
        nodes=[node],
        edges=[
            PipelineEdge(
                source=node.name,
                target=node.name,
                condition=RouteCondition(field="answer.answer", equals="uga"),
            )
        ],
        entry_nodes=[node.name],
        finish_nodes=[node.name],
        limits=PipelineLimits(max_iterations=2, max_duration_seconds=10),
    )
    return Catalog(
        llms=base.llms,
        agents=base.agents,
        nodes={(node.node_id, node.version): node},
        pipelines={(pipeline.pipeline_id, pipeline.version): pipeline},
    )


def _completed_execution(
    pipeline_run_id,
    *,
    execution_seq: int,
    node: str,
    answer: str,
    started_at: datetime,
) -> NodeExecution:
    return NodeExecution(
        node_execution_id=uuid4(),
        pipeline_run_id=pipeline_run_id,
        execution_seq=execution_seq,
        visit_no=1,
        iteration_no=execution_seq,
        attempt=1,
        node=node,
        node_version=1,
        agent="Fake agent",
        agent_version=1,
        provider="fake",
        model="fake-model",
        prompt=[],
        user_input_included=True,
        raw_response=f'{{"answer":"{answer}"}}',
        answer={"answer": answer},
        usage=TokenUsage(
            input_tokens=10,
            output_tokens=5,
            total_tokens=15,
            source=UsageSource.PROVIDER,
        ),
        started_at=started_at,
        finished_at=started_at,
        duration_ms=0,
        status=NodeStatus.COMPLETED,
    )


def _persisted_attempt(
    pipeline_run_id,
    execution: NodeExecution,
    *,
    node_id: str,
) -> AttemptRecord:
    return AttemptRecord(
        partition_id="default",
        pipeline_run_id=pipeline_run_id,
        node_execution_id=execution.node_execution_id,
        execution_seq=execution.execution_seq,
        attempt=execution.attempt,
        visit=execution.visit_no,
        iteration=execution.iteration_no,
        node=execution.node,
        node_id=node_id,
        node_version=1,
        agent="Fake agent",
        agent_id="fake_agent",
        agent_version=1,
        llm_config_id="fake",
        llm_config_version=1,
        provider="fake",
        model="fake-model",
        status=execution.status.value,
        raw_response=execution.raw_response,
        answer=execution.answer,
        validation_errors=execution.schema_errors,
        retry_reason=execution.retry_reason,
        retryable=execution.retryable,
        usage=execution.usage,
        started_at=execution.started_at,
        finished_at=execution.finished_at,
        duration_ms=execution.duration_ms,
        error={"message": execution.error} if execution.error else None,
    )
