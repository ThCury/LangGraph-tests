"""Composição determinística do prompt efetivamente enviado."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

from langchain_core.messages import BaseMessage, HumanMessage, SystemMessage

from app.domain import AgentVersion, InputPolicy, NodeVersion


class PromptComposer:
    @staticmethod
    def compose(
        agent: AgentVersion,
        node: NodeVersion,
        *,
        user_input: str | None,
        previous_messages: Sequence[BaseMessage] = (),
    ) -> list[BaseMessage]:
        messages: list[BaseMessage] = [SystemMessage(content=agent.system_prompt)]
        messages.extend(SystemMessage(content=value) for value in agent.extra_prompts)
        messages.append(
            SystemMessage(
                content=(
                    "Retorne somente JSON válido compatível com este JSON Schema: "
                    + json.dumps(agent.response_schema, ensure_ascii=False, sort_keys=True)
                )
            )
        )
        if node.context_prompt:
            messages.append(SystemMessage(content=node.context_prompt))
        if node.input_policy is InputPolicy.IGNORE_USER:
            messages.extend(
                message for message in previous_messages if not isinstance(message, HumanMessage)
            )
        else:
            messages.extend(previous_messages)
        if node.input_policy is InputPolicy.INCLUDE and user_input is not None:
            messages.append(HumanMessage(content=user_input))
        if node.constant_trigger:
            messages.append(HumanMessage(content=node.constant_trigger))
        return messages

    @staticmethod
    def serialize(messages: Sequence[BaseMessage]) -> list[dict[str, Any]]:
        return [
            {
                "role": message.type,
                "content": message.content,
            }
            for message in messages
        ]
