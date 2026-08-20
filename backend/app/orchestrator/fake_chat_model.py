"""Modelo determinístico para testes e desenvolvimento sem provider externo."""

from __future__ import annotations

from typing import Any

from langchain_core.callbacks import CallbackManagerForLLMRun
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field, PrivateAttr


class FakeChatModel(BaseChatModel):
    responses: list[str] = Field(default_factory=lambda: ['{"answer": "ok"}'])
    model_name: str = "fake-model"
    input_tokens: int = 10
    output_tokens: int = 5
    _position: int = PrivateAttr(default=0)

    @property
    def _llm_type(self) -> str:
        return "auditable-fake"

    @property
    def _identifying_params(self) -> dict[str, Any]:
        return {"model_name": self.model_name}

    def _generate(
        self,
        messages: list[BaseMessage],
        stop: list[str] | None = None,
        run_manager: CallbackManagerForLLMRun | None = None,
        **kwargs: Any,
    ) -> ChatResult:
        del messages, stop, run_manager, kwargs
        index = min(self._position, len(self.responses) - 1)
        content = self.responses[index]
        self._position += 1
        message = AIMessage(
            content=content,
            usage_metadata={
                "input_tokens": self.input_tokens,
                "output_tokens": self.output_tokens,
                "total_tokens": self.input_tokens + self.output_tokens,
            },
            response_metadata={"model": self.model_name, "provider": "fake"},
        )
        return ChatResult(generations=[ChatGeneration(message=message)])

