from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class Agent:
    name: str
    prompts: tuple[str, ...]


class AgentFactory:
    """Cria a configuração de um agente, sem vinculá-lo a uma LLM."""

    @staticmethod
    def create(
        name: str,
        system_prompt: str | None = None,
        extra_prompts: Sequence[str] = (),
    ) -> Agent:
        prompts = []
        if system_prompt:
            prompts.append(system_prompt)
        prompts.extend(extra_prompts)

        return Agent(name=name, prompts=tuple(prompts))
