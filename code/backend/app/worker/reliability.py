"""Retry transitório e reconciliação de comandos duráveis do worker."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime

from pydantic import ValidationError

from app.application.commands import RunPipelineCommand
from app.application.configuration.catalog import Catalog
from app.application.errors import InvalidRequestError, PayloadTooLargeError
from app.application.models import RunFilters
from app.application.ports import CommandPublisher, RunStore
from app.core.settings import Settings
from app.domain import PipelineStatus

logger = logging.getLogger(__name__)
CommandHandler = Callable[[RunPipelineCommand], Awaitable[None]]


class RetryingCommandHandler:
    """Mantém a entrega sem ACK enquanto falhas transitórias recebem backoff."""

    def __init__(
        self,
        handler: CommandHandler,
        *,
        delays: Sequence[float] = (1.0, 5.0, 30.0),
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if any(delay < 0 for delay in delays):
            raise ValueError("Atrasos de retry nao podem ser negativos")
        self.handler = handler
        self.delays = tuple(float(delay) for delay in delays)
        self.sleep = sleep

    async def __call__(self, command: RunPipelineCommand) -> None:
        for retry_no in range(len(self.delays) + 1):
            try:
                await self.handler(command)
                return
            except Exception as exc:
                if not _is_transient(exc) or retry_no >= len(self.delays):
                    raise
                delay = self.delays[retry_no]
                logger.warning(
                    "run_command_retrying",
                    extra={
                        "pipeline_run_id": str(command.pipeline_run_id),
                        "retry_no": retry_no + 1,
                        "delay_seconds": delay,
                        "error_type": type(exc).__name__,
                    },
                )
                await self.sleep(delay)


class RunReconciler:
    """Republica runs sem lease para fechar janelas entre Cassandra e RabbitMQ."""

    def __init__(
        self,
        catalog: Catalog,
        store: RunStore,
        publisher: CommandPublisher,
        settings: Settings,
        *,
        worker_id: str,
        stale_after_seconds: float = 30.0,
    ) -> None:
        self.catalog = catalog
        self.store = store
        self.publisher = publisher
        self.settings = settings
        self.worker_id = worker_id
        self.stale_after_seconds = max(0.0, stale_after_seconds)

    async def reconcile_once(self) -> int:
        now = datetime.now(UTC)
        republished = 0
        for status in (
            PipelineStatus.QUEUED,
            PipelineStatus.RUNNING,
            PipelineStatus.CANCELLING,
        ):
            runs = await self.store.list_runs(
                self.settings.partition_id,
                RunFilters(status=status),
                limit=500,
            )
            for run in runs:
                reference = run.started_at or run.created_at
                if (now - reference).total_seconds() < self.stale_after_seconds:
                    continue
                lease = await self.store.acquire_lease(
                    run.partition_id,
                    run.pipeline_run_id,
                    f"{self.worker_id}:reconciler",
                    self.settings.worker_lease_seconds,
                )
                if lease is None:
                    continue
                try:
                    await self.publisher.publish_run(
                        RunPipelineCommand(
                            partition_id=run.partition_id,
                            pipeline_run_id=run.pipeline_run_id,
                            pipeline_id=run.pipeline_id,
                            pipeline_version=run.pipeline_version,
                            fence_token=lease.fence_token,
                        )
                    )
                    republished += 1
                finally:
                    await self.store.release_lease(
                        run.partition_id, run.pipeline_run_id, lease
                    )
        return republished

    async def run_forever(
        self,
        *,
        interval_seconds: float = 30.0,
        stop: asyncio.Event | None = None,
    ) -> None:
        interval = max(1.0, interval_seconds)
        while stop is None or not stop.is_set():
            try:
                await self.reconcile_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("run_reconciliation_failed")
            try:
                if stop is None:
                    await asyncio.sleep(interval)
                else:
                    await asyncio.wait_for(stop.wait(), timeout=interval)
            except TimeoutError:
                pass


def _is_transient(error: Exception) -> bool:
    if isinstance(error, (InvalidRequestError, PayloadTooLargeError, ValidationError)):
        return False
    return True
