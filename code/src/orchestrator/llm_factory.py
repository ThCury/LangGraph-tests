from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_ollama import ChatOllama


class LLMFactory:
    """Cria modelos do LangChain sem expor o provedor aos nodes."""

    @classmethod
    def create(
        cls,
        provider: str = "ollama",
        model: str = "qwen3:8b",
        **options: Any,
    ) -> BaseChatModel:
        provider = provider.lower()

        if provider == "ollama":
            return cls._create_ollama(model, **options)

        raise ValueError(f"Provedor de LLM não suportado: {provider}")

    @staticmethod
    def _create_ollama(model: str, **options: Any) -> BaseChatModel:
        return ChatOllama(model=model, **options)
