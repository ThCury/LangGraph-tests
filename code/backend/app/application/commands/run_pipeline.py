from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class RunPipelineCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")

    partition_id: str = Field(min_length=1)
    pipeline_run_id: UUID
    pipeline_id: str = Field(min_length=1)
    pipeline_version: int = Field(ge=1)
    fence_token: int = Field(default=0, ge=0)
