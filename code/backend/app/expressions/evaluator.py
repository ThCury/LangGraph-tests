"""Avaliação total das expressões de roteamento.

"Total" é literal: ``avaliar`` nunca levanta em tempo de execução. Um caminho que não
existe resolve para ``AUSENTE`` e propaga como falso, e a lista de caminhos ausentes
volta no resultado para que o estado de verificação possa auditá-la.

A escolha é deliberada. Levantar exceção dentro de um roteador é o modo de falha que
esta refatoração está eliminando: hoje ``PipelineIterationLimitError`` sobe de dentro
de ``_condition_router`` e chega ao usuário como falha genérica da execução.
"""

from __future__ import annotations

import ast
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.expressions.ausente import AUSENTE
from app.expressions.parser import (
    LITERAIS_NOMEADOS,
    PSEUDO_ATRIBUTOS_TAMANHO,
    Caminho,
    ExpressaoInvalida,
    formatar_caminho,
    literal_de,
    segmentos_de,
)


@dataclass(slots=True)
class ResultadoExpressao:
    """Valor bruto da expressão mais os caminhos que não existiam no estado."""

    valor: Any
    caminhos_ausentes: tuple[str, ...] = field(default=())

    @property
    def verdadeiro(self) -> bool:
        return self.valor is not AUSENTE and bool(self.valor)

    @property
    def indefinido(self) -> bool:
        return bool(self.caminhos_ausentes)


class _Avaliador:
    def __init__(self, escopo: Mapping[str, Any]) -> None:
        self.escopo = escopo
        self.ausentes: list[str] = []

    def avaliar(self, no: ast.AST) -> Any:
        if isinstance(no, ast.Expression):
            return self.avaliar(no.body)
        if isinstance(no, ast.Constant):
            return no.value
        if isinstance(no, (ast.List, ast.Tuple)):
            return [self.avaliar(item) for item in no.elts]
        if isinstance(no, ast.BoolOp):
            return self._booleano(no)
        if isinstance(no, ast.UnaryOp):
            if isinstance(no.op, ast.Not):
                return not _verdade(self.avaliar(no.operand))
            literal = literal_de(no)
            if literal is not None:
                return literal
            raise ExpressaoInvalida("Sinal só é permitido antes de um número literal")
        if isinstance(no, ast.Compare):
            return self._comparar(no)
        if isinstance(no, (ast.Name, ast.Attribute, ast.Subscript)):
            return self._resolver(no)
        raise ExpressaoInvalida(f"Construção {type(no).__name__} não é avaliável")

    def _booleano(self, no: ast.BoolOp) -> bool:
        if isinstance(no.op, ast.And):
            for operando in no.values:
                if not _verdade(self.avaliar(operando)):
                    return False
            return True
        for operando in no.values:
            if _verdade(self.avaliar(operando)):
                return True
        return False

    def _comparar(self, no: ast.Compare) -> bool:
        esquerda = self.avaliar(no.left)
        for operador, no_direita in zip(no.ops, no.comparators, strict=True):
            direita = self.avaliar(no_direita)
            if not _aplicar_operador(operador, esquerda, direita):
                return False
            esquerda = direita
        return True

    def _resolver(self, no: ast.AST) -> Any:
        caminho = segmentos_de(no)
        raiz = caminho[0]
        if len(caminho) == 1 and isinstance(raiz, str) and raiz in LITERAIS_NOMEADOS:
            return LITERAIS_NOMEADOS[raiz]
        valor = self._descer(caminho)
        if valor is AUSENTE:
            self._registrar_ausente(caminho)
        return valor

    def _descer(self, caminho: Caminho) -> Any:
        raiz = caminho[0]
        if not isinstance(raiz, str) or raiz not in self.escopo:
            return AUSENTE
        valor: Any = self.escopo[raiz]
        for segmento in caminho[1:]:
            valor = _passo(valor, segmento)
            if valor is AUSENTE:
                return AUSENTE
        return valor

    def _registrar_ausente(self, caminho: Caminho) -> None:
        texto = formatar_caminho(caminho)
        if texto not in self.ausentes:
            self.ausentes.append(texto)


def _passo(valor: Any, segmento: Any) -> Any:
    if valor is AUSENTE or valor is None:
        return AUSENTE
    if isinstance(valor, Mapping):
        if segmento in valor:
            return valor[segmento]
        if isinstance(segmento, str) and segmento in PSEUDO_ATRIBUTOS_TAMANHO:
            return len(valor)
        return AUSENTE
    if isinstance(valor, (str, bytes)):
        if isinstance(segmento, str) and segmento in PSEUDO_ATRIBUTOS_TAMANHO:
            return len(valor)
        return AUSENTE
    if isinstance(valor, Sequence):
        if isinstance(segmento, bool):
            return AUSENTE
        if isinstance(segmento, int):
            if -len(valor) <= segmento < len(valor):
                return valor[segmento]
            return AUSENTE
        if isinstance(segmento, str) and segmento in PSEUDO_ATRIBUTOS_TAMANHO:
            return len(valor)
        return AUSENTE
    if isinstance(segmento, str):
        return getattr(valor, segmento, AUSENTE)
    return AUSENTE


def _verdade(valor: Any) -> bool:
    if valor is AUSENTE:
        return False
    return bool(valor)


def _aplicar_operador(operador: ast.cmpop, esquerda: Any, direita: Any) -> bool:
    ausente = esquerda is AUSENTE or direita is AUSENTE
    if isinstance(operador, ast.Eq):
        return False if ausente else _iguais(esquerda, direita)
    if isinstance(operador, ast.NotEq):
        return True if ausente else not _iguais(esquerda, direita)
    if isinstance(operador, ast.In):
        return False if ausente else _contem(direita, esquerda)
    if isinstance(operador, ast.NotIn):
        return False if ausente else not _contem(direita, esquerda)
    if ausente:
        return False
    try:
        if isinstance(operador, ast.Lt):
            return bool(esquerda < direita)
        if isinstance(operador, ast.LtE):
            return bool(esquerda <= direita)
        if isinstance(operador, ast.Gt):
            return bool(esquerda > direita)
        if isinstance(operador, ast.GtE):
            return bool(esquerda >= direita)
    except TypeError:
        # Comparar texto com número é erro de autoria, mas não pode derrubar a
        # execução no meio do roteamento: vale falso, e o caminho fica auditável.
        return False
    raise ExpressaoInvalida(f"Operador {type(operador).__name__} não é permitido")


def _iguais(esquerda: Any, direita: Any) -> bool:
    # bool é subclasse de int: sem esta guarda, `1 == true` seria verdadeiro e um
    # schema que devolve número passaria por um teste escrito para booleano.
    if isinstance(esquerda, bool) != isinstance(direita, bool):
        return False
    try:
        return bool(esquerda == direita)
    except TypeError:
        return False


def _contem(recipiente: Any, item: Any) -> bool:
    if isinstance(recipiente, Mapping):
        try:
            return item in recipiente
        except TypeError:
            return False
    if isinstance(recipiente, (str, bytes)):
        return isinstance(item, type(recipiente)) and item in recipiente
    if isinstance(recipiente, Sequence):
        return any(_iguais(item, elemento) for elemento in recipiente)
    return False


def avaliar_arvore(arvore: ast.Expression, escopo: Mapping[str, Any]) -> ResultadoExpressao:
    avaliador = _Avaliador(escopo)
    valor = avaliador.avaliar(arvore)
    return ResultadoExpressao(valor=valor, caminhos_ausentes=tuple(avaliador.ausentes))
