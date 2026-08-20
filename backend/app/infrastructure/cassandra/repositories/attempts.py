from __future__ import annotations

from decimal import Decimal
from typing import Any

from ..buckets import sequence_bucket
from ..codec import json_dumps
from ..models import NodeAttempt
from .base import Repository, rows


class NodeAttemptRepository(Repository):
    def __init__(self, session: Any, keyspace: str, *, bucket_size: int = 250) -> None:
        super().__init__(session, keyspace)
        if bucket_size < 1:
            raise ValueError("bucket_size must be positive")
        self.bucket_size = bucket_size

    async def save(self, attempt: NodeAttempt, *, ttl_seconds: int = 0) -> None:
        if ttl_seconds < 0:
            raise ValueError("ttl_seconds cannot be negative")
        columns = (
            "partition_id,pipeline_run_id,bucket_no,execution_seq,attempt_no,node_execution_id,"
            "visit_no,iteration_no,node_id,node_version,agent_id,agent_version,llm_config_id,"
            "llm_config_version,provider,model,provider_model_version,provider_request_id,status,"
            "retry_reason,retryable,fence_token,"
            "prompt_original,prompt_effective,prompt_hash,prompt_size_bytes,user_input_included,"
            "prompt_content_ref,prompt_mime_type,response_raw,response_json,response_hash,"
            "response_size_bytes,response_content_ref,response_mime_type,validation_errors,"
            "input_tokens,output_tokens,total_tokens,token_source,estimated_cost,currency,"
            "pricing_version,queued_at,started_at,first_token_at,finished_at,duration_ms,error_json"
        )
        values = (
            attempt.partition_id, attempt.pipeline_run_id,
            sequence_bucket(attempt.execution_seq, self.bucket_size),
            attempt.execution_seq, attempt.attempt_no, attempt.node_execution_id, attempt.visit_no,
            attempt.iteration_no, attempt.node_id, attempt.node_version, attempt.agent_id,
            attempt.agent_version, attempt.llm_config_id, attempt.llm_config_version,
            attempt.provider, attempt.model, attempt.provider_model_version,
            attempt.provider_request_id, attempt.status, attempt.retry_reason,
            attempt.retryable, attempt.fence_token, attempt.prompt_original,
            attempt.prompt_effective, attempt.prompt_hash, attempt.prompt_size_bytes,
            attempt.user_input_included, attempt.prompt_content_ref, attempt.prompt_mime_type,
            attempt.response_raw,
            json_dumps(attempt.response_json) if attempt.response_json is not None else None,
            attempt.response_hash, attempt.response_size_bytes, attempt.response_content_ref,
            attempt.response_mime_type, list(attempt.validation_errors),
            attempt.input_tokens, attempt.output_tokens, attempt.total_tokens, attempt.token_source,
            Decimal(attempt.estimated_cost) if attempt.estimated_cost is not None else None,
            attempt.currency, attempt.pricing_version, attempt.queued_at, attempt.started_at,
            attempt.first_token_at, attempt.finished_at, attempt.duration_ms,
            json_dumps(attempt.error_json) if attempt.error_json is not None else None,
        )
        placeholders = ",".join(["%s"] * len(values))
        ttl = " USING TTL %s" if ttl_seconds else ""
        params = values + ((ttl_seconds,) if ttl_seconds else ())
        await self.session.execute(
            f"INSERT INTO {self.table('node_attempts_by_run_bucket')} ({columns}) "
            f"VALUES ({placeholders}) IF NOT EXISTS{ttl}",
            params,
        )

    async def list_bucket(
        self, partition_id: str, pipeline_run_id: Any, bucket_no: int
    ) -> list[Any]:
        result = await self.session.execute(
            f"SELECT * FROM {self.table('node_attempts_by_run_bucket')} "
            "WHERE partition_id=%s AND pipeline_run_id=%s AND bucket_no=%s",
            (partition_id, pipeline_run_id, bucket_no),
        )
        return rows(result)

    async def list_run(
        self, partition_id: str, pipeline_run_id: Any, *, max_execution_seq: int
    ) -> list[Any]:
        """Read the bounded attempt buckets needed for a known run high-water mark."""
        if max_execution_seq < 0:
            raise ValueError("max_execution_seq cannot be negative")
        collected: list[Any] = []
        for bucket_no in range(
            sequence_bucket(max_execution_seq or 1, self.bucket_size) + 1
        ):
            collected.extend(await self.list_bucket(partition_id, pipeline_run_id, bucket_no))
        return collected
