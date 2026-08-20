"""Factory de agentes, sem vínculo com uma LLM."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from jsonschema import Draft202012Validator, SchemaError

from app.domain import AgentVersion, RetryPolicy

DEFAULT_RESPONSE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {"answer": {}},
    "required": ["answer"],
}


class AgentFactory:
    @staticmethod
    def create(
        *,
        name: str,
        system_prompt: str,
        description: str = "",
        extra_prompts: Sequence[str] = (),
        response_schema: dict[str, Any] | None = None,
        retry_policy: RetryPolicy | None = None,
        agent_id: str | None = None,
        version: int = 1,
        partition_id: str = "default",
    ) -> AgentVersion:
        schema = response_schema if response_schema is not None else DEFAULT_RESPONSE_SCHEMA
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError as exc:
            raise ValueError(f"JSON Schema inválido: {exc.message}") from exc
        return AgentVersion(
            partition_id=partition_id,
            agent_id=agent_id or name,
            version=version,
            name=name,
            description=description,
            system_prompt=system_prompt,
            extra_prompts=list(extra_prompts),
            response_schema=schema,
            retry_policy=retry_policy or RetryPolicy(),
        )
