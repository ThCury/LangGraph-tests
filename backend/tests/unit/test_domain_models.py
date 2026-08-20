from datetime import UTC

import pytest
from pydantic import ValidationError

from app.domain import (
    AgentVersion,
    LLMConfigVersion,
    PipelineKind,
    PipelineVersion,
    TokenUsage,
    validate_pipeline_transition,
)

SCHEMA = {
    "type": "object",
    "properties": {"answer": {"type": "string"}},
    "required": ["answer"],
}


def test_versioned_definitions_use_utc_and_are_strict() -> None:
    config = LLMConfigVersion(
        llm_config_id="local",
        name="Local",
        provider="ollama",
        model="qwen3:8b",
    )

    assert config.created_at.tzinfo is UTC
    with pytest.raises(ValidationError):
        LLMConfigVersion(
            llm_config_id="local",
            name="Local",
            provider="ollama",
            model="qwen3:8b",
            secret="must-not-be-accepted",
        )


@pytest.mark.parametrize(
    "unsafe",
    [
        {"api_key": "plaintext"},
        {"client_kwargs": {"headers": {"Authorization": "Bearer plaintext"}}},
        {"nested": [{"client_secret": "plaintext"}]},
    ],
)
def test_llm_configuration_rejects_inline_secrets(unsafe: dict) -> None:
    with pytest.raises(ValidationError, match="credencial inline"):
        LLMConfigVersion(
            llm_config_id="unsafe",
            name="Unsafe",
            provider="openai",
            model="gpt",
            parameters=unsafe,
        )


def test_llm_endpoint_rejects_url_userinfo_but_accepts_credential_reference() -> None:
    with pytest.raises(ValidationError, match="endpoint.*credenciais"):
        LLMConfigVersion(
            llm_config_id="unsafe",
            name="Unsafe",
            provider="ollama",
            model="qwen",
            endpoint="http://user:password@ollama:11434",
        )

    config = LLMConfigVersion(
        llm_config_id="safe",
        name="Safe",
        provider="openai",
        model="gpt",
        credential_ref="env://OPENAI_API_KEY",
        parameters={"max_tokens": 100},
    )

    assert config.credential_ref == "env://OPENAI_API_KEY"


def test_usage_is_aggregated_without_cassandra_counters() -> None:
    left = TokenUsage(input_tokens=10, output_tokens=2, source="provider")
    right = TokenUsage(input_tokens=4, output_tokens=3, source="provider")

    result = left.plus(right)

    assert result.model_dump() == {
        "input_tokens": 14,
        "output_tokens": 5,
        "total_tokens": 19,
        "source": "provider",
    }


def test_pipeline_contract_rejects_unknown_node() -> None:
    agent = AgentVersion(
        agent_id="a",
        name="A",
        system_prompt="system",
        response_schema=SCHEMA,
    )
    from app.domain import NodeVersion

    node = NodeVersion(
        node_id="n",
        name="n",
        agent_id=agent.agent_id,
        agent_version=1,
        llm_config_id="llm",
        llm_config_version=1,
    )
    with pytest.raises(ValidationError, match="Nodes não registrados"):
        PipelineVersion(
            pipeline_id="p",
            name="P",
            kind=PipelineKind.GRAPH,
            nodes=[node],
            entry_nodes=["missing"],
            finish_nodes=["n"],
        )


def test_terminal_pipeline_status_cannot_return_to_running() -> None:
    with pytest.raises(ValueError, match="completed -> running"):
        validate_pipeline_transition("completed", "running")
