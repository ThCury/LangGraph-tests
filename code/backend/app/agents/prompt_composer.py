"""Composição determinística do prompt efetivamente enviado."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from langchain_core.messages import BaseMessage, HumanMessage, SystemMessage

from app.domain import AgentVersion, InputPolicy, NodeVersion

_QUEBRA = chr(10)


class PromptComposer:
    @staticmethod
    def compose(
        agent: AgentVersion,
        node: NodeVersion,
        *,
        user_input: str | None,
        previous_messages: Sequence[BaseMessage] = (),
        canais: Mapping[str, Any] | None = None,
    ) -> list[BaseMessage]:
        """Monta o prompt efetivo.

        Quando o node declara ``reads``, os canais listados **substituem** o histórico
        de mensagens em vez de complementá-lo. É a diferença entre um prompt cujo
        tamanho depende do conteúdo dos canais e um que cresce a cada visita ao node —
        num ciclo, a segunda forma estoura a janela do modelo e o orçamento de tokens.
        """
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
        if node.reads:
            messages.extend(PromptComposer._mensagens_de_canais(node.reads, canais or {}))
            if node.input_policy is InputPolicy.INCLUDE and user_input is not None:
                messages.append(HumanMessage(content=user_input))
            if node.constant_trigger:
                messages.append(HumanMessage(content=node.constant_trigger))
            return messages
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
    def _mensagens_de_canais(
        leituras: Sequence[str], canais: Mapping[str, Any]
    ) -> list[BaseMessage]:
        mensagens: list[BaseMessage] = []
        for leitura in leituras:
            nome, _, limite = leitura.partition(":")
            valor = PromptComposer._resolver_leitura(nome.strip(), canais)
            if limite:
                valor = PromptComposer._ultimos(valor, limite.strip())
            if valor is None:
                continue
            corpo = (
                valor
                if isinstance(valor, str)
                else json.dumps(valor, ensure_ascii=False, sort_keys=True, default=str)
            )
            rotulo = f"Conteúdo do canal `{nome.strip()}`:"
            mensagens.append(SystemMessage(content=rotulo + _QUEBRA + corpo))
        return mensagens

    @staticmethod
    def _resolver_leitura(nome: str, canais: Mapping[str, Any]) -> Any:
        valor: Any = canais
        for parte in nome.split("."):
            if isinstance(valor, Mapping) and parte in valor:
                valor = valor[parte]
            else:
                return None
        return valor

    @staticmethod
    def _ultimos(valor: Any, limite: str) -> Any:
        prefixo = "ultimos_"
        if not limite.startswith(prefixo) or not isinstance(valor, list):
            return valor
        try:
            quantidade = int(limite[len(prefixo) :])
        except ValueError:
            return valor
        return valor[-quantidade:] if quantidade > 0 else []

    @staticmethod
    def serialize(messages: Sequence[BaseMessage]) -> list[dict[str, Any]]:
        return [
            {
                "role": message.type,
                "content": message.content,
            }
            for message in messages
        ]
