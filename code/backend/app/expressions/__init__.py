"""Linguagem de expressão das transições de pipeline.

Uma expressão é texto no YAML, texto no snapshot imutável e texto no checksum. É por
isso que ``Expressao`` guarda a ``fonte``: a árvore é recompilada a partir dela quando
o worker reconstrói o catálogo de uma execução, sem que nada além de uma string precise
atravessar a persistência.

Uso típico::

    expressao = Expressao.compilar("parecer.aprovado == true", raizes=frozenset({"parecer"}))
    expressao.avaliar({"parecer": {"aprovado": True}})       # -> True

``compilar`` levanta ``ExpressaoInvalida`` e é chamada na carga do catálogo, de modo que
uma expressão malformada impede a API de subir em vez de falhar durante a execução.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from app.expressions.ausente import AUSENTE, esta_ausente
from app.expressions.evaluator import ResultadoExpressao, avaliar_arvore
from app.expressions.parser import (
    ExpressaoInvalida,
    analisar,
    extrair_caminhos,
    formatar_caminho,
    raizes_de,
    validar_raizes,
)

__all__ = [
    "AUSENTE",
    "Expressao",
    "ExpressaoInvalida",
    "ResultadoExpressao",
    "esta_ausente",
]


@dataclass(frozen=True)
class Expressao:
    """Expressão compilada. Comparável e hashável pela fonte."""

    fonte: str
    _arvore: ast.Expression = field(init=False, compare=False, repr=False, hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_arvore", analisar(self.fonte))

    @classmethod
    def compilar(cls, fonte: str, *, raizes: frozenset[str] | None = None) -> Expressao:
        """Valida sintaxe, lista de permissão de nós e, quando dada, as raízes do escopo."""
        expressao = cls(fonte.strip())
        if raizes is not None:
            validar_raizes(expressao._arvore, raizes)
        return expressao

    def raizes_usadas(self) -> frozenset[str]:
        """Primeiro segmento de cada caminho, para validação cruzada com os canais."""
        return raizes_de(self._arvore)

    def caminhos(self) -> tuple[str, ...]:
        """Caminhos completos, para conferir contra o schema de saída do agente."""
        return tuple(formatar_caminho(caminho) for caminho in extrair_caminhos(self._arvore))

    def avaliar_detalhado(self, escopo: Mapping[str, Any]) -> ResultadoExpressao:
        """Valor bruto mais os caminhos ausentes. Nunca levanta."""
        return avaliar_arvore(self._arvore, escopo)

    def avaliar(self, escopo: Mapping[str, Any]) -> bool:
        """Verdade booleana da expressão. Nunca levanta."""
        return self.avaliar_detalhado(escopo).verdadeiro

    def __str__(self) -> str:
        return self.fonte
