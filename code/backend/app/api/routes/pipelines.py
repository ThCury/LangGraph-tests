from typing import Annotated

from fastapi import APIRouter, Depends, Query

from app.api.dependencies import get_execution_service
from app.api.schemas import PipelineListResponse, PipelineResponse
from app.application.services import ExecutionService

router = APIRouter(prefix="/pipelines", tags=["pipelines"])


@router.get("", response_model=PipelineListResponse)
async def list_pipelines(
    partition_id: Annotated[str, Query(min_length=1, max_length=128)],
    service: Annotated[ExecutionService, Depends(get_execution_service)],
) -> PipelineListResponse:
    return PipelineListResponse(
        items=[
            PipelineResponse.from_summary(item)
            for item in service.list_pipelines(partition_id)
        ]
    )

