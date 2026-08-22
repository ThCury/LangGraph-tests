"""Descoberta e leitura dos arquivos de autoria.

Dois diretórios, um arquivo por definição::

    code/config/agents/*.yaml      um agente (com a sua LLM e o schema de saída)
    code/config/pipelines/*.yaml   uma pipeline (com os seus estados e transições)

Os diretórios ``llms/``, ``nodes/`` e ``schemas/`` não existem mais: LLM, node e schema
passaram a ser blocos dentro do arquivo de quem os usa.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from app.authoring.errors import ErroDeAutoria

DIRETORIO_DE_AGENTES = "agents"
DIRETORIO_DE_PIPELINES = "pipelines"

_EXTENSOES = ("*.yaml", "*.yml")

_HERANCA = {
    "llms": "a LLM agora é um bloco `llm:` dentro do arquivo do agente",
    "nodes": "o node agora é um item de `estados:` dentro do arquivo da pipeline",
    "schemas": "o schema agora é o bloco `saida:` dentro do arquivo do agente",
}


def arquivos_de(raiz: Path, diretorio: str) -> list[Path]:
    alvo = raiz / diretorio
    if not alvo.is_dir():
        raise ErroDeAutoria(
            arquivo=str(alvo),
            campo=None,
            problema="diretório de configuração ausente",
            correcao=f"crie {diretorio}/ com um arquivo .yaml por definição",
        )
    encontrados: list[Path] = []
    for padrao in _EXTENSOES:
        encontrados.extend(alvo.glob(padrao))
    return sorted(encontrados)


def avisar_diretorios_antigos(raiz: Path) -> None:
    """Falha cedo e com explicação quando sobrou um diretório do formato antigo.

    Deixar ``llms/`` para trás não quebraria nada — ele seria simplesmente ignorado —, e
    é justamente por isso que vale avisar: quem editasse aqueles arquivos ficaria sem
    entender por que a mudança não surtia efeito.
    """
    for nome, explicacao in _HERANCA.items():
        if (raiz / nome).is_dir():
            raise ErroDeAutoria(
                arquivo=str(raiz / nome),
                campo=None,
                problema="diretório do formato antigo ainda existe",
                correcao=f"{explicacao}; apague o diretório",
            )


def ler(caminho: Path) -> dict[str, Any]:
    try:
        conteudo = yaml.safe_load(caminho.read_text(encoding="utf-8"))
    except yaml.YAMLError as erro:
        raise ErroDeAutoria(
            arquivo=caminho.name,
            campo=None,
            problema=f"YAML inválido: {erro}",
            correcao="confira a indentação",
        ) from erro
    if conteudo is None:
        raise ErroDeAutoria(arquivo=caminho.name, campo=None, problema="arquivo vazio")
    if not isinstance(conteudo, dict):
        raise ErroDeAutoria(
            arquivo=caminho.name,
            campo=None,
            problema="o arquivo precisa começar com um mapa de chaves",
            correcao="um arquivo descreve uma definição, não uma lista",
        )
    return conteudo
