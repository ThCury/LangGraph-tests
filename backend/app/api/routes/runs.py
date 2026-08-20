from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Query, status

from app.api.dependencies import get_execution_service
from app.api.schemas import (
    AttemptListResponse,
    AttemptResponse,
    RunListResponse,
    RunResponse,
    StartRunRequest,
)
from app.application.models import RunFilters
from app.application.services import ExecutionService
from app.domain import PipelineStatus

router = APIRouter(prefix="/runs", tags=["runs"])


@router.post("", response_model=RunResponse, status_code=status.HTTP_202_ACCEPTED)
async def start_run(
    body: StartRunRequest,
    idempotency_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=200)
    ],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    requested_by: Annotated[
        str | None, Header(alias="X-User-ID", max_length=200)
    ] = None,
) -> RunResponse:
    run = await service.start_run(
        partition_id=body.partition_id,
        pipeline_id=body.pipeline_id,
        pipeline_version=body.pipeline_version,
        input_value=body.input,
        idempotency_key=idempotency_key,
        requested_by=requested_by or "anonymous",
    )
    return RunResponse.from_record(run)


@router.get("", response_model=RunListResponse)
async def list_runs(
    partition_id: Annotated[str, Query(min_length=1, max_length=128)],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    pipeline_id: Annotated[str | None, Query(max_length=200)] = None,
    run_status: Annotated[
        PipelineStatus | None, Query(alias="status")
    ] = None,
    started_from: datetime | None = None,
    started_to: datetime | None = None,
    model: Annotated[str | None, Query(max_length=200)] = None,
    agent: Annotated[str | None, Query(max_length=200)] = None,
    page_size: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=500)] = None,
) -> RunListResponse:
    page = await service.list_runs(
        partition_id,
        RunFilters(
            pipeline_id=pipeline_id,
            status=run_status,
            started_from=started_from,
            started_to=started_to,
            model=model,
            agent=agent,
        ),
        page_size=page_size,
        cursor=cursor,
    )
    return RunListResponse(
        items=[RunResponse.from_record(item) for item in page.items],
        next_cursor=page.next_cursor,
    )


@router.get("/{pipeline_run_id}", response_model=RunResponse)
async def get_run(
    pipeline_run_id: UUID,
    partition_id: Annotated[str, Query(min_length=1, max_length=128)],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
) -> RunResponse:
    return RunResponse.from_record(await service.get_run(partition_id, pipeline_run_id))


@router.get("/{pipeline_run_id}/nodes", response_model=AttemptListResponse)
async def list_run_nodes(
    pipeline_run_id: UUID,
    partition_id: Annotated[str, Query(min_length=1, max_length=128)],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
) -> AttemptListResponse:
    attempts = await service.list_attempts(partition_id, pipeline_run_id)
    return AttemptListResponse(
        items=[AttemptResponse.from_record(item) for item in attempts]
    )


@router.post("/{pipeline_run_id}/cancel", response_model=RunResponse)
async def cancel_run(
    pipeline_run_id: UUID,
    partition_id: Annotated[str, Query(min_length=1, max_length=128)],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
    requested_by: Annotated[
        str | None, Header(alias="X-User-ID", max_length=200)
    ] = None,
) -> RunResponse:
    return RunResponse.from_record(
        await service.cancel_run(
            partition_id,
            pipeline_run_id,
            requested_by=requested_by or "anonymous",
        )
    )
