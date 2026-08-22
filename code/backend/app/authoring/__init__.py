"""Camada de autoria: traduz o YAML em português para os modelos de domínio.

Ponto de entrada único: ``compilar_catalogo``. Somente
``app.application.configuration.catalog`` deve importar deste pacote — a fronteira é
verificada por ``tests/unit/test_layer_boundary.py``.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from app.authoring.compiler import compilar_agente, compilar_pipeline
from app.authoring.errors import ErroDeAutoria
from app.authoring.loader import (
    DIRETORIO_DE_AGENTES,
    DIRETORIO_DE_PIPELINES,
    arquivos_de,
    avisar_diretorios_antigos,
    ler,
)
from app.domain import AgentVersion, LLMConfigVersion, NodeVersion, PipelineVersion

__all__ = ["CatalogoCompilado", "ErroDeAutoria", "compilar_catalogo"]


@dataclass(frozen=True)
class CatalogoCompilado:
    llms: dict[tuple[str, int], LLMConfigVersion]
    agents: dict[tuple[str, int], AgentVersion]
    nodes: dict[tuple[str, int], NodeVersion]
    pipelines: dict[tuple[str, int], PipelineVersion]


def compilar_catalogo(raiz: Path, *, partition_id: str = "default") -> CatalogoCompilado:
    avisar_diretorios_antigos(raiz)

    agents: dict[tuple[str, int], AgentVersion] = {}
    llms: dict[tuple[str, int], LLMConfigVersion] = {}
    for caminho in arquivos_de(raiz, DIRETORIO_DE_AGENTES):
        agente, llm = compilar_agente(
            ler(caminho), arquivo=caminho.name, partition_id=partition_id
        )
        _registrar(agents, (agente.agent_id, agente.version), agente, caminho.name, "agente")
        _registrar(llms, (llm.llm_config_id, llm.version), llm, caminho.name, "llm")

    nodes: dict[tuple[str, int], NodeVersion] = {}
    pipelines: dict[tuple[str, int], PipelineVersion] = {}
    for caminho in arquivos_de(raiz, DIRETORIO_DE_PIPELINES):
        definicao, extras = compilar_pipeline(
            ler(caminho),
            arquivo=caminho.name,
            partition_id=partition_id,
            agentes=agents,
        )
        _registrar(
            pipelines,
            (definicao.pipeline_id, definicao.version),
            definicao,
            caminho.name,
            "pipeline",
        )
        for llm in extras:
            _registrar(llms, (llm.llm_config_id, llm.version), llm, caminho.name, "llm")
        for node in definicao.nodes:
            # O nome do estado é único dentro da pipeline; o par com a versão da
            # pipeline mantém a chave global estável entre pipelines diferentes.
            nodes[(node.node_id, node.version)] = node

    if not pipelines:
        raise ErroDeAutoria(
            arquivo=str(raiz / DIRETORIO_DE_PIPELINES),
            campo=None,
            problema="nenhuma pipeline encontrada",
            correcao="crie um arquivo .yaml descrevendo uma pipeline",
        )
    return CatalogoCompilado(llms=llms, agents=agents, nodes=nodes, pipelines=pipelines)


def _registrar(
    destino: dict[tuple[str, int], object],
    chave: tuple[str, int],
    valor: object,
    arquivo: str,
    rotulo: str,
) -> None:
    if chave in destino:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=None,
            problema=f"{rotulo} {chave[0]}@{chave[1]} já foi declarado em outro arquivo",
            correcao="use um identificador diferente, ou suba a versão",
        )
    destino[chave] = valor
