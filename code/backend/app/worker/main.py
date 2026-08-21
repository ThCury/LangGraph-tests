from __future__ import annotations

import asyncio
import os
import socket
from contextlib import suppress
from uuid import uuid4

from prometheus_client import start_http_server

from app.application.runtime import BackendRuntime
from app.core.logging import configure_logging
from app.core.settings import get_settings
from app.core.tracing import configure_tracing
from app.worker.executor import PipelineWorker
from app.worker.reliability import RetryingCommandHandler, RunReconciler


async def run_worker() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    configure_tracing(
        settings.model_copy(update={"otel_service_name": "agent-platform-worker"})
    )
    start_http_server(settings.worker_metrics_port, addr="0.0.0.0")
    runtime = await BackendRuntime.create(settings)
    worker_id = f"{socket.gethostname()}:{os.getpid()}:{str(uuid4())[:8]}"
    worker = PipelineWorker(
        runtime.catalog,
        runtime.store,
        settings,
        worker_id=worker_id,
    )
    retrying_handler = RetryingCommandHandler(
        worker.handle,
        delays=_retry_delays(os.getenv("WORKER_RETRY_DELAYS_SECONDS", "1,5,30")),
    )
    reconciler = RunReconciler(
        runtime.catalog,
        runtime.store,
        runtime.broker,
        settings,
        worker_id=worker_id,
        stale_after_seconds=float(os.getenv("WORKER_RECONCILE_STALE_SECONDS", "30")),
    )
    stop_reconciler = asyncio.Event()
    reconcile_task = asyncio.create_task(
        reconciler.run_forever(
            interval_seconds=float(os.getenv("WORKER_RECONCILE_INTERVAL_SECONDS", "30")),
            stop=stop_reconciler,
        )
    )
    try:
        await runtime.broker.consume_runs(retrying_handler)
    finally:
        stop_reconciler.set()
        reconcile_task.cancel()
        with suppress(asyncio.CancelledError):
            await reconcile_task
        await runtime.close()


def _retry_delays(value: str) -> tuple[float, ...]:
    return tuple(float(item.strip()) for item in value.split(",") if item.strip())


def main() -> None:
    try:
        asyncio.run(run_worker())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
