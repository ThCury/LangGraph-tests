"""Análise sintática restrita das expressões de roteamento.

A árvore vem de ``ast.parse(fonte, mode="eval")``: o parser é o do próprio CPython,
então precedência e associatividade são as que qualquer leitor espera de
``a == 1 and b > 2``. O que este módulo acrescenta é uma lista de permissão estrita
de nós. ``eval``, ``exec`` e ``compile`` nunca são chamados sobre a expressão.

Como não existe nó ``Call`` permitido, não há caminho para ``__import__("os")`` nem
para ``().__class__.__bases__``: a recusa é estrutural, não uma lista de bloqueio.
"""

from __future__ import annotations

import ast
from typing import Final

LITERAIS_NOMEADOS: Final[dict[str, object]] = {
    "true": True,
    "false": False,
    "null": None,
    "True": True,
    "False": False,
    "None": None,
}

PSEUDO_ATRIBUTOS_TAMANHO: Final[frozenset[str]] = frozenset({"length", "tamanho"})

_NOS_PERMITIDOS: Final[tuple[type[ast.AST], ...]] = (
    ast.Expression,
    ast.BoolOp,
    ast.And,
    ast.Or,
    ast.UnaryOp,
    ast.Not,
    ast.USub,
    ast.UAdd,
    ast.Compare,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
    ast.In,
    ast.NotIn,
    ast.Name,
    ast.Load,
    ast.Attribute,
    ast.Subscript,
    ast.Constant,
    ast.List,
    ast.Tuple,
)

_DESCRICAO_DE_NO: Final[dict[str, str]] = {
    "Call": "chamada de função não é permitida",
    "Lambda": "lambda não é permitido",
    "BinOp": "operação aritmética não é permitida",
    "IfExp": "expressão condicional não é permitida",
    "Dict": "literal de dicionário não é permitido",
    "Set": "literal de conjunto não é permitido",
    "ListComp": "compreensão de lista não é permitida",
    "SetComp": "compreensão de conjunto não é permitida",
    "DictComp": "compreensão de dicionário não é permitida",
    "GeneratorExp": "gerador não é permitido",
    "JoinedStr": "f-string não é permitida",
    "FormattedValue": "f-string não é permitida",
    "NamedExpr": "atribuição com := não é permitida",
    "Starred": "desempacotamento com * não é permitido",
    "Await": "await não é permitido",
    "Yield": "yield não é permitido",
    "Slice": "fatiamento não é permitido; use um índice inteiro",
    "Is": "use == em lugar de is",
    "IsNot": "use != em lugar de is not",
    "Add": "operação aritmética não é permitida",
    "Mod": "operação aritmética não é permitida",
}


class ExpressaoInvalida(ValueError):
    """Sintaxe fora da gramática, nó proibido ou raiz desconhecida."""


Segmento = str | int
Caminho = tuple[Segmento, ...]


def formatar_caminho(caminho: Caminho) -> str:
    partes: list[str] = []
    for indice, segmento in enumerate(caminho):
        if isinstance(segmento, int):
            partes.append(f"[{segmento}]")
        elif indice == 0:
            partes.append(segmento)
        else:
            partes.append(f".{segmento}")
    return "".join(partes)


def analisar(fonte: str) -> ast.Expression:
    """Devolve a árvore validada ou levanta ``ExpressaoInvalida``."""
    texto = fonte.strip()
    if not texto:
        raise ExpressaoInvalida("Expressão vazia")
    try:
        arvore = ast.parse(texto, mode="eval")
    except SyntaxError as erro:
        raise ExpressaoInvalida(f"Expressão com sintaxe inválida: {erro.msg}") from erro
    for no in ast.walk(arvore):
        if isinstance(no, _NOS_PERMITIDOS):
            continue
        nome = type(no).__name__
        motivo = _DESCRICAO_DE_NO.get(nome, f"construção {nome} não é permitida")
        raise ExpressaoInvalida(f"Expressão inválida: {motivo}")
    for no in ast.walk(arvore):
        if isinstance(no, ast.Subscript):
            _validar_indice(no)
        if isinstance(no, ast.UnaryOp) and isinstance(no.op, (ast.USub, ast.UAdd)):
            _validar_sinal(no)
        _validar_segmento_privado(no)
    return arvore


def _validar_sinal(no: ast.UnaryOp) -> None:
    """Sinal só é aceito sobre literal numérico.

    Permitir ``-1`` é necessário para ``itens[-1]`` e para comparar com negativos, mas
    ``-parecer.nota`` seria aritmética sobre o estado, que está fora da gramática.
    """
    operando = no.operand
    if not isinstance(operando, ast.Constant) or isinstance(operando.value, bool):
        raise ExpressaoInvalida("Sinal só é permitido antes de um número literal")
    if not isinstance(operando.value, (int, float)):
        raise ExpressaoInvalida("Sinal só é permitido antes de um número literal")


def literal_de(no: ast.AST) -> str | int | float | None:
    """Valor de um literal, aceitando sinal. ``None`` quando o nó não é literal."""
    if isinstance(no, ast.Constant) and isinstance(no.value, (str, int, float)):
        return no.value
    if isinstance(no, ast.UnaryOp) and isinstance(no.op, (ast.USub, ast.UAdd)):
        interno = no.operand
        if isinstance(interno, ast.Constant) and isinstance(interno.value, (int, float)):
            valor = interno.value
            return -valor if isinstance(no.op, ast.USub) else valor
    return None


def _validar_segmento_privado(no: ast.AST) -> None:
    """Recusa qualquer segmento iniciado por ``_``.

    Sem isto, ``().__class__.__bases__`` atravessaria a lista de permissão de nós: são
    apenas ``Tuple`` e ``Attribute``. O avaliador cai em ``getattr`` para objetos que não
    são mapa nem sequência, e é essa porta que a regra fecha — de forma estrutural, na
    compilação, e não por lista de nomes bloqueados.
    """
    nome: str | None = None
    if isinstance(no, ast.Attribute):
        nome = no.attr
    elif isinstance(no, ast.Name):
        nome = no.id
    elif isinstance(no, ast.Subscript):
        valor = literal_de(no.slice)
        if isinstance(valor, str):
            nome = valor
    if nome is not None and nome.startswith("_"):
        raise ExpressaoInvalida(
            f"Expressão não pode acessar {nome!r}: nomes iniciados por _ são reservados"
        )


def _validar_indice(no: ast.Subscript) -> None:
    valor = literal_de(no.slice)
    if not isinstance(valor, (str, int)) or isinstance(valor, bool):
        raise ExpressaoInvalida(
            "Índice precisa ser um literal de texto ou inteiro, como itens[0] ou dados['chave']"
        )


def extrair_caminhos(arvore: ast.Expression) -> tuple[Caminho, ...]:
    """Caminhos completos referenciados pela expressão, na ordem em que aparecem."""
    caminhos: list[Caminho] = []
    vistos: set[Caminho] = set()
    for no in ast.walk(arvore):
        if not isinstance(no, (ast.Name, ast.Attribute, ast.Subscript)):
            continue
        if _tem_pai_de_caminho(arvore, no):
            continue
        caminho = segmentos_de(no)
        if caminho[0] in LITERAIS_NOMEADOS and len(caminho) == 1:
            continue
        if caminho not in vistos:
            vistos.add(caminho)
            caminhos.append(caminho)
    return tuple(caminhos)


def _tem_pai_de_caminho(arvore: ast.Expression, alvo: ast.AST) -> bool:
    """True quando o nó é apenas o prefixo de um caminho maior (``a`` em ``a.b``)."""
    for no in ast.walk(arvore):
        if isinstance(no, (ast.Attribute, ast.Subscript)) and no.value is alvo:
            return True
    return False


def segmentos_de(no: ast.AST) -> Caminho:
    if isinstance(no, ast.Name):
        return (no.id,)
    if isinstance(no, ast.Attribute):
        return (*segmentos_de(no.value), no.attr)
    if isinstance(no, ast.Subscript):
        valor = literal_de(no.slice)
        if not isinstance(valor, (str, int)) or isinstance(valor, bool):
            raise ExpressaoInvalida("Índice precisa ser um literal de texto ou inteiro")
        return (*segmentos_de(no.value), valor)
    raise ExpressaoInvalida(f"Construção {type(no).__name__} não forma um caminho de estado")


def raizes_de(arvore: ast.Expression) -> frozenset[str]:
    raizes = {
        str(caminho[0])
        for caminho in extrair_caminhos(arvore)
        if str(caminho[0]) not in LITERAIS_NOMEADOS
    }
    return frozenset(raizes)


def validar_raizes(arvore: ast.Expression, permitidas: frozenset[str]) -> None:
    desconhecidas = sorted(raizes_de(arvore) - permitidas)
    if not desconhecidas:
        return
    disponiveis = ", ".join(sorted(permitidas)) or "nenhuma"
    raise ExpressaoInvalida(
        f"Expressão referencia {', '.join(desconhecidas)}, que não existe. "
        f"Raízes válidas: {disponiveis}"
    )
