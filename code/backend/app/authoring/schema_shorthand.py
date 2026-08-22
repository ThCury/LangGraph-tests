"""Tradução de ``saida:`` para JSON Schema.

Escrever JSON Schema à mão num arquivo separado por agente é a maior parte do atrito
de criar um agente hoje. O atalho cobre o caso comum em duas linhas e mantém uma
escapada para o caso que precisa de tudo.

Três formas, em ordem de poder:

1. **Atalho plano** — valor escalar é o tipo. Toda chave é obrigatória::

       saida:
         aprovado: booleano
         motivo: texto

2. **Detalhe por campo** — valor é um mapa com restrições::

       saida:
         sons:
           tipo: lista
           de: texto
           valores: [UGA, GRR, HMM]
           min_itens: 3

3. **Escapada total** — ``saida_json_schema:`` com JSON Schema cru, para o que não
   couber acima.

As chaves de restrição são explícitas por tipo (``min_itens`` para lista,
``min_tamanho`` para texto, ``min_valor`` para número) em lugar de um ``minimo:``
sobrecarregado. Um compilador precisa de mapeamento inequívoco, e a mensagem de erro
fica muito melhor.
"""

from __future__ import annotations

from typing import Any, Final

from app.authoring.errors import ErroDeAutoria

DRAFT: Final[str] = "https://json-schema.org/draft/2020-12/schema"

TIPOS: Final[dict[str, str]] = {
    "texto": "string",
    "numero": "number",
    "inteiro": "integer",
    "booleano": "boolean",
    "objeto": "object",
    "lista": "array",
    # aliases em inglês, aceitos sem documentar como forma preferida
    "string": "string",
    "number": "number",
    "integer": "integer",
    "boolean": "boolean",
    "object": "object",
    "array": "array",
}

#: restrição -> (chave do JSON Schema, tipos onde se aplica)
RESTRICOES: Final[dict[str, tuple[str, frozenset[str]]]] = {
    "min_itens": ("minItems", frozenset({"array"})),
    "max_itens": ("maxItems", frozenset({"array"})),
    "min_tamanho": ("minLength", frozenset({"string"})),
    "max_tamanho": ("maxLength", frozenset({"string"})),
    "min_valor": ("minimum", frozenset({"number", "integer"})),
    "max_valor": ("maximum", frozenset({"number", "integer"})),
    "padrao": ("pattern", frozenset({"string"})),
}

_SUGESTAO: Final[dict[str, str]] = {
    "min_itens": "min_tamanho (texto) ou min_valor (número)",
    "max_itens": "max_tamanho (texto) ou max_valor (número)",
    "min_tamanho": "min_itens (lista) ou min_valor (número)",
    "max_tamanho": "max_itens (lista) ou max_valor (número)",
    "min_valor": "min_tamanho (texto) ou min_itens (lista)",
    "max_valor": "max_tamanho (texto) ou max_itens (lista)",
    "padrao": "valores, para restringir a uma lista fechada",
}

CHAVES_DE_CAMPO: Final[frozenset[str]] = frozenset(
    {"tipo", "de", "valores", "campos", "opcional", "descricao", *RESTRICOES}
)


def compilar_saida(saida: Any, *, arquivo: str) -> dict[str, Any]:
    """Traduz o bloco ``saida:`` para um JSON Schema completo."""
    if not isinstance(saida, dict) or not saida:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="saida",
            problema="precisa ser um mapa de campo para tipo",
            correcao="por exemplo: saida:\n  aprovado: booleano\n  motivo: texto",
        )
    corpo = _objeto(saida, arquivo=arquivo, caminho="saida")
    return {"$schema": DRAFT, **corpo}


def _objeto(campos: dict[str, Any], *, arquivo: str, caminho: str) -> dict[str, Any]:
    propriedades: dict[str, Any] = {}
    obrigatorios: list[str] = []
    for nome, declaracao in campos.items():
        if not isinstance(nome, str):
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=caminho,
                problema=f"nome de campo inválido: {nome!r}",
                correcao="use texto como nome de campo",
            )
        propriedades[nome] = _campo(
            declaracao, arquivo=arquivo, caminho=f"{caminho}.{nome}"
        )
        if not (isinstance(declaracao, dict) and declaracao.get("opcional") is True):
            obrigatorios.append(nome)
    esquema: dict[str, Any] = {
        "type": "object",
        "additionalProperties": False,
        "properties": propriedades,
    }
    if obrigatorios:
        esquema["required"] = obrigatorios
    return esquema


def _campo(declaracao: Any, *, arquivo: str, caminho: str) -> dict[str, Any]:
    if isinstance(declaracao, str):
        return {"type": _tipo(declaracao, arquivo=arquivo, caminho=caminho)}
    if not isinstance(declaracao, dict):
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema=f"declaração inválida: {declaracao!r}",
            correcao="use um tipo (texto, numero, inteiro, booleano, objeto, lista) "
            "ou um mapa com a chave tipo",
        )

    desconhecidas = sorted(set(declaracao) - CHAVES_DE_CAMPO)
    if desconhecidas:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema=f"chave desconhecida: {', '.join(desconhecidas)}",
            correcao=f"chaves aceitas: {', '.join(sorted(CHAVES_DE_CAMPO))}",
        )

    if "tipo" not in declaracao:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema="falta a chave tipo",
            correcao="por exemplo: {tipo: lista, de: texto, min_itens: 3}",
        )
    tipo = _tipo(declaracao["tipo"], arquivo=arquivo, caminho=caminho)
    esquema: dict[str, Any] = {"type": tipo}
    if declaracao.get("descricao"):
        esquema["description"] = str(declaracao["descricao"])

    valores = declaracao.get("valores")
    if tipo == "array":
        item: dict[str, Any] = {}
        if "de" in declaracao:
            item["type"] = _tipo(declaracao["de"], arquivo=arquivo, caminho=f"{caminho}.de")
        if valores is not None:
            item["enum"] = _lista(valores, arquivo=arquivo, caminho=f"{caminho}.valores")
        esquema["items"] = item or {}
    elif valores is not None:
        esquema["enum"] = _lista(valores, arquivo=arquivo, caminho=f"{caminho}.valores")
    elif "de" in declaracao:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema="a chave de só se aplica a tipo lista",
            correcao="remova de, ou troque o tipo para lista",
        )

    if tipo == "object":
        aninhados = declaracao.get("campos")
        if not isinstance(aninhados, dict) or not aninhados:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=caminho,
                problema="tipo objeto precisa da chave campos",
                correcao="por exemplo: {tipo: objeto, campos: {titulo: texto}}",
            )
        esquema.update(_objeto(aninhados, arquivo=arquivo, caminho=f"{caminho}.campos"))
        esquema["type"] = "object"
    elif "campos" in declaracao:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema="a chave campos só se aplica a tipo objeto",
            correcao="remova campos, ou troque o tipo para objeto",
        )

    for chave, valor in declaracao.items():
        if chave not in RESTRICOES:
            continue
        alvo, permitidos = RESTRICOES[chave]
        if tipo not in permitidos:
            sugestao = _SUGESTAO.get(chave, "consulte as chaves aceitas")
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=caminho,
                problema=f"{chave} não se aplica a tipo {declaracao['tipo']}",
                correcao=f"você quis dizer {sugestao}?",
            )
        esquema[alvo] = valor
    return esquema


def _tipo(valor: Any, *, arquivo: str, caminho: str) -> str:
    if not isinstance(valor, str) or valor not in TIPOS:
        aceitos = "texto, numero, inteiro, booleano, objeto, lista"
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema=f"tipo desconhecido: {valor!r}",
            correcao=f"tipos aceitos: {aceitos}",
        )
    return TIPOS[valor]


def _lista(valor: Any, *, arquivo: str, caminho: str) -> list[Any]:
    if not isinstance(valor, list) or not valor:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=caminho,
            problema="valores precisa ser uma lista não vazia",
            correcao="por exemplo: valores: [UGA, GRR, HMM]",
        )
    return list(valor)
