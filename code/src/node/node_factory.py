from collections.abc import Callable
from dataclasses import dataclass
from operator import add
from typing import Annotated, Any

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import BaseMessage, SystemMessage
from langgraph.graph import MessagesState

from src.agents import Agent


def sum_usage(left: dict[str, int], right: dict[str, int]) -> dict[str, int]:
    keys = {"input_tokens", "output_tokens", "total_tokens"}
    return {key: left.get(key, 0) + right.get(key, 0) for key in keys}


class NodeState(MessagesState):
    responses: Annotated[list[dict[str, Any]], add]
    usage: Annotated[dict[str, int], sum_usage]


NodeAction = Callable[[NodeState], dict[str, Any]]


@dataclass(frozen=True)
class Node:
    name: str
    action: NodeAction


class NodeFactory:
    """Cria um node combinando um agente com a LLM escolhida para ele."""

    @staticmethod
    def create(
        agent: Agent,
        llm: BaseChatModel,
        name: str | None = None,
    ) -> Node:
        node_name = name or agent.name

        def call_llm(state: NodeState) -> dict[str, Any]:
            messages: list[BaseMessage] = [
                SystemMessage(content=prompt) for prompt in agent.prompts
            ]
            messages.extend(state["messages"])

            answer = llm.invoke(messages)
            usage_metadata = getattr(answer, "usage_metadata", None) or {}
            response_metadata = answer.response_metadata

            input_tokens = usage_metadata.get(
                "input_tokens", response_metadata.get("prompt_eval_count", 0)
            )
            output_tokens = usage_metadata.get(
                "output_tokens", response_metadata.get("eval_count", 0)
            )
            total_tokens = usage_metadata.get(
                "total_tokens", input_tokens + output_tokens
            )

            usage = {
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "total_tokens": total_tokens,
            }
            response = {
                "node": node_name,
                "agent": agent.name,
                "model": response_metadata.get("model_name")
                or response_metadata.get("model"),
                "answer": answer.content,
                "usage": usage,
            }

            return {
                "messages": [answer],
                "responses": [response],
                "usage": usage,
            }

        return Node(name=node_name, action=call_llm)
