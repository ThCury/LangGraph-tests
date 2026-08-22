"""Sentinela para caminho declarado que não existe no estado em tempo de execução.

Usar ``None`` como "não existe" seria ambíguo: ``None`` é um valor legítimo que um
agente pode gravar num canal. ``AUSENTE`` distingue "o canal não tem esse campo" de
"o campo existe e vale nulo", e é isso que permite auditar um caminho errado sem
transformá-lo em falha de execução.
"""

from __future__ import annotations

from typing import Any, Final


class _Ausente:
    """Singleton falsy que representa a ausência de um caminho."""

    __slots__ = ()
    _instancia: _Ausente | None = None

    def __new__(cls) -> _Ausente:
        if cls._instancia is None:
            cls._instancia = super().__new__(cls)
        return cls._instancia

    def __bool__(self) -> bool:
        return False

    def __repr__(self) -> str:
        return "AUSENTE"


AUSENTE: Final[_Ausente] = _Ausente()


def esta_ausente(valor: Any) -> bool:
    return valor is AUSENTE
