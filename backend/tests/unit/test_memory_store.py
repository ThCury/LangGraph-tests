from uuid import uuid4

import pytest

from app.application.errors import StaleWorkerError
from app.application.memory import InMemoryRunStore
from app.application.models import AttemptRecord, RunRecord


@pytest.mark.asyncio
async def test_reacquired_lease_increments_fence_and_rejects_old_worker() -> None:
    store = InMemoryRunStore()
    run = RunRecord(
        pipeline_run_id=uuid4(),
        partition_id="default",
        pipeline_id="pipeline",
        pipeline_version=1,
        run_number=1,
        input={},
        input_hash="hash",
    )
    assert await store.create_run(run)
    first = await store.acquire_lease("default", run.pipeline_run_id, "worker-1", 30)
    assert first is not None
    assert await store.set_event_fence("default", run.pipeline_run_id, first.fence_token)
    assert await store.release_lease("default", run.pipeline_run_id, first)

    second = await store.acquire_lease("default", run.pipeline_run_id, "worker-2", 30)
    assert second is not None
    assert second.fence_token == first.fence_token + 1
    assert await store.set_event_fence("default", run.pipeline_run_id, second.fence_token)

    stale_attempt = AttemptRecord(
        partition_id="default",
        pipeline_run_id=run.pipeline_run_id,
        node_execution_id=uuid4(),
        execution_seq=1,
        attempt=1,
        node="node",
        node_id="node",
        agent="agent",
        agent_id="agent",
        llm_config_id="llm",
        provider="fake",
        model="fake",
        status="completed",
    )
    with pytest.raises(StaleWorkerError):
        await store.save_attempt(stale_attempt, fence_token=first.fence_token)
