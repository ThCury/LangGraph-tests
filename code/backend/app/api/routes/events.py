from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import StreamingResponse

from app.api.dependencies import get_execution_service
from app.api.schemas import EventResponse
from app.application.services import ExecutionService
from app.core.settings import Settings
from app.domain import PipelineStatus

router = APIRouter(prefix="/runs", tags=["events"])
_TERMINAL_EVENTS = {
    "pipeline_completed",
    "pipeline_failed",
    "pipeline_cancelled",
}
_TERMINAL_STATUSES = {
    PipelineStatus.COMPLETED,
    PipelineStatus.FAILED,
    PipelineStatus.CANCELLED,
}


@router.get("/{pipeline_run_id}/events", response_class=StreamingResponse)
async def stream_events(
    request: Request,
    pipeline_run_id: UUID,
    partition_id: Annotated[str, Query(min_length=1, max_length=128)],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    cursor: str | None = Query(default=None, max_length=500),
    last_event_id: Annotated[
        str | None, Header(alias="Last-Event-ID", max_length=500)
    ] = None,
) -> StreamingResponse:
    await service.get_run(partition_id, pipeline_run_id)
    try:
        after_sequence = parse_event_cursor(cursor or last_event_id)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    settings: Settings = getattr(request.app.state, "settings", Settings())
    return StreamingResponse(
        _event_stream(
            request,
            service,
            partition_id,
            pipeline_run_id,
            after_sequence,
            poll_seconds=max(0.05, settings.sse_poll_interval_seconds),
            heartbeat_seconds=max(1, settings.sse_heartbeat_seconds),
            bucket_size=max(1, settings.events_per_bucket),
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-store",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


async def _event_stream(
    request: Request,
    service: ExecutionService,
    partition_id: str,
    pipeline_run_id: UUID,
    after_sequence: int,
    *,
    poll_seconds: float,
    heartbeat_seconds: int,
    bucket_size: int,
) -> AsyncIterator[str]:
    sequence = after_sequence
    idle = 0.0
    while not await request.is_disconnected():
        events = await service.events_after(partition_id, pipeline_run_id, sequence)
        if events:
            idle = 0.0
            for event in events:
                sequence = max(sequence, event.event_seq)
                payload = EventResponse.from_record(event).model_dump(mode="json")
                cursor = (
                    f"{(event.event_seq - 1) // bucket_size}:"
                    f"{event.event_seq}:{event.event_id}"
                )
                yield (
                    f"id: {cursor}\n"
                    f"event: {event.type}\n"
                    f"data: {json.dumps(payload, ensure_ascii=False, separators=(',', ':'))}\n\n"
                )
                if event.type in _TERMINAL_EVENTS:
                    return
        else:
            run = await service.get_run(partition_id, pipeline_run_id)
            if run.status in _TERMINAL_STATUSES:
                # O status e projetado por CAS antes do evento terminal. Espere
                # a reparacao desse pequeno intervalo, mas feche imediatamente
                # quando o high-water terminal ja existir, mesmo em timelines
                # com mais de uma pagina.
                if await _has_terminal_event(service, partition_id, pipeline_run_id):
                    return
            idle += poll_seconds
            if idle >= heartbeat_seconds:
                idle = 0.0
                yield ": heartbeat\n\n"
        await asyncio.sleep(poll_seconds)


async def _has_terminal_event(
    service: ExecutionService,
    partition_id: str,
    pipeline_run_id: UUID,
) -> bool:
    sequence = 0
    while True:
        page = await service.events_after(partition_id, pipeline_run_id, sequence)
        if not page:
            return False
        if any(event.type in _TERMINAL_EVENTS for event in page):
            return True
        next_sequence = max(event.event_seq for event in page)
        if next_sequence <= sequence:
            return False
        sequence = next_sequence


def parse_event_cursor(value: str | None) -> int:
    if not value:
        return 0
    if value.isdigit():
        return int(value)
    parts = value.split(":", 2)
    if len(parts) == 3 and parts[1].isdigit():
        return int(parts[1])
    # Clientes antigos guardavam apenas o UUID do evento. Sem o sequence no
    # cursor, a opcao segura e reaplicar o stream; event_id evita duplicacao na UI.
    try:
        UUID(value)
        return 0
    except ValueError as exc:
        raise ValueError("Cursor SSE invalido") from exc
