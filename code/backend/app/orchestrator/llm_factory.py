"""Registro de adapters LangChain. Nodes não conhecem detalhes de provider."""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Any

from langchain_core.language_models import BaseChatModel

from app.domain import LLMConfigVersion, LLMProvider
from app.orchestrator.fake_chat_model import FakeChatModel

ProviderBuilder = Callable[[LLMConfigVersion], BaseChatModel]


class LLMFactory:
    _builders: dict[str, ProviderBuilder] = {}

    @classmethod
    def register(cls, provider: str, builder: ProviderBuilder, *, replace: bool = False) -> None:
        key = provider.lower()
        if key in cls._builders and not replace:
            raise ValueError(f"Provider já registrado: {key}")
        cls._builders[key] = builder

    @classmethod
    def create(
        cls,
        config: LLMConfigVersion | None = None,
        *,
        provider: str = "ollama",
        model: str = "qwen3:8b",
        **options: Any,
    ) -> BaseChatModel:
        """Cria por contrato versionado ou pela assinatura curta de desenvolvimento."""
        if config is None:
            config = LLMConfigVersion(
                llm_config_id=options.pop("llm_config_id", f"{provider}_{model}"),
                name=options.pop("name", model),
                provider=provider,
                model=model,
                endpoint=options.pop("base_url", options.pop("endpoint", None)),
                temperature=options.pop("temperature", None),
                max_tokens=options.pop("max_tokens", options.pop("num_predict", None)),
                timeout_seconds=options.pop("timeout_seconds", 60),
                parameters=options,
            )
        key = config.provider.value
        try:
            builder = cls._builders[key]
        except KeyError as exc:
            raise ValueError(f"Provedor de LLM não suportado: {key}") from exc
        return builder(config)


def _create_ollama(config: LLMConfigVersion) -> BaseChatModel:
    from langchain_ollama import ChatOllama

    options = dict(config.parameters)
    if config.endpoint:
        options["base_url"] = config.endpoint
    if config.temperature is not None:
        options["temperature"] = config.temperature
    if config.max_tokens is not None:
        options["num_predict"] = config.max_tokens
    options.setdefault("client_kwargs", {"timeout": config.timeout_seconds})
    return ChatOllama(model=config.model, **options)


def _create_anthropic(config: LLMConfigVersion) -> BaseChatModel:
    credential = _resolve_credential(config.credential_ref)

    from langchain_anthropic import ChatAnthropic

    options = dict(config.parameters)
    if config.endpoint:
        options["base_url"] = config.endpoint
    if credential is not None:
        options["api_key"] = credential
    if config.temperature is not None:
        options["temperature"] = config.temperature
    if config.max_tokens is not None:
        options["max_tokens"] = config.max_tokens
    options.setdefault("timeout", config.timeout_seconds)
    return ChatAnthropic(model=config.model, **options)


def _resolve_credential(reference: str | None) -> str | None:
    if reference is None:
        return None
    scheme, separator, name = reference.partition("://")
    if separator != "://" or scheme.lower() != "env" or not name:
        raise ValueError(
            f"Referência de credencial não suportada: {reference!r}; esperado env://VARIAVEL"
        )
    try:
        return os.environ[name]
    except KeyError as exc:
        raise ValueError(
            f"Credencial ausente: defina a variável de ambiente {name}"
        ) from exc


def _create_fake(config: LLMConfigVersion) -> BaseChatModel:
    options = dict(config.parameters)
    responses = options.pop("responses", ['{"answer": "ok"}'])
    return FakeChatModel(
        responses=responses,
        model_name=config.model,
        input_tokens=options.pop("input_tokens", 10),
        output_tokens=options.pop("output_tokens", 5),
    )


LLMFactory.register(LLMProvider.OLLAMA, _create_ollama)
LLMFactory.register(LLMProvider.ANTHROPIC, _create_anthropic)
LLMFactory.register(LLMProvider.FAKE, _create_fake)
