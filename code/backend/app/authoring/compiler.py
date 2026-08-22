"""Compila o YAML de autoria nos modelos de domínio.

Esta é a única camada que conhece o vocabulário em português. Ela recebe os dicionários
lidos dos arquivos e emite ``AgentVersion``, ``LLMConfigVersion``, ``NodeVersion`` e
``PipelineVersion`` — que continuam sendo o que o motor executa, o que o snapshot
serializa e o que entra no checksum.

Fronteira a respeitar: nada fora de ``app.application.configuration.catalog`` deve
importar deste pacote. É o que impede o vocabulário de autoria de vazar para o worker.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Final

from app.authoring.errors import ErroDeAutoria
from app.authoring.schema_shorthand import compilar_saida
from app.domain import (
    AgentVersion,
    ChannelReducer,
    ChannelType,
    LLMConfigVersion,
    NodeKind,
    NodeVersion,
    PipelineEdge,
    PipelineKind,
    PipelineLimits,
    PipelineVersion,
    RetryPolicy,
    RouteCondition,
    StateChannel,
)
from app.expressions import Expressao, ExpressaoInvalida
from app.routing import raizes_validas
from app.state.channels import validar_canais

#: ``created_at`` fixo quando o YAML não declara um. Timestamp variável mudaria o
#: checksum a cada arranque e faria o seeder recusar a própria definição.
EPOCA: Final[datetime] = datetime(2000, 1, 1, tzinfo=UTC)

MOTIVOS_DE_RETENTATIVA: Final[dict[str, str]] = {
    "json_invalido": "invalid_json",
    "schema_invalido": "schema_validation_error",
    "erro_do_provedor": "provider_error",
}

CHAVES_DE_AGENTE: Final[frozenset[str]] = frozenset(
    {
        "agente",
        "versao",
        "nome",
        "descricao",
        "llm",
        "instrucoes",
        "instrucoes_extra",
        "saida",
        "saida_json_schema",
        "tentativas",
        "criado_em",
        "criado_por",
    }
)

CHAVES_DE_LLM: Final[frozenset[str]] = frozenset(
    {
        "provedor",
        "modelo",
        "endpoint",
        "credencial",
        "temperatura",
        "tokens_maximos",
        "timeout_segundos",
        "parametros",
    }
)

CHAVES_DE_PIPELINE: Final[frozenset[str]] = frozenset(
    {
        "pipeline",
        "versao",
        "nome",
        "descricao",
        "entrada",
        "estado",
        "orcamento",
        "inicial",
        "estados",
        "criado_em",
        "criado_por",
    }
)

CHAVES_DE_ESTADO: Final[frozenset[str]] = frozenset(
    {
        "estado",
        "tipo",
        "agente",
        "llm",
        "le",
        "escreve",
        "expressao",
        "quando_ausente",
        "contexto",
        "gatilho_fixo",
        "ignora_entrada_do_usuario",
        "timeout_segundos",
        "visitas_maximas",
        "ao_exceder_visitas",
        "vai_para",
        "saidas",
        "desfecho",
        "mensagem",
        "pergunta",
    }
)

TIPOS_IMPLEMENTADOS: Final[frozenset[str]] = frozenset(
    {"agente", "verificacao", "final"}
)


def compilar_agente(
    dados: dict[str, Any], *, arquivo: str, partition_id: str
) -> tuple[AgentVersion, LLMConfigVersion]:
    _recusar_chaves(dados, CHAVES_DE_AGENTE, arquivo=arquivo, campo="(raiz)")
    agente_id = _texto(dados, "agente", arquivo=arquivo, obrigatorio=True)
    versao = _inteiro(dados, "versao", arquivo=arquivo, default=1)
    nome = _texto(dados, "nome", arquivo=arquivo) or agente_id
    instrucoes = _texto(dados, "instrucoes", arquivo=arquivo, obrigatorio=True)

    if "saida" in dados and "saida_json_schema" in dados:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="saida",
            problema="declare saida ou saida_json_schema, não as duas",
            correcao="use saida para o atalho e saida_json_schema para JSON Schema cru",
        )
    if "saida_json_schema" in dados:
        esquema = dados["saida_json_schema"]
        if not isinstance(esquema, dict) or not esquema:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo="saida_json_schema",
                problema="precisa ser um JSON Schema",
                correcao="ou use o atalho saida:",
            )
    elif "saida" in dados:
        esquema = compilar_saida(dados["saida"], arquivo=arquivo)
    else:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="saida",
            problema="o agente precisa declarar o formato da resposta",
            correcao="por exemplo: saida:\n  aprovado: booleano\n  motivo: texto",
        )

    llm = _compilar_llm(
        dados.get("llm"),
        arquivo=arquivo,
        campo="llm",
        llm_id=f"{agente_id}_llm",
        versao=versao,
        partition_id=partition_id,
        obrigatorio=True,
        response_schema=esquema,
    )
    assert llm is not None

    criado_em, criado_por = _metadados(dados, arquivo=arquivo)
    agente = AgentVersion(
        partition_id=partition_id,
        agent_id=agente_id,
        version=versao,
        name=nome,
        description=_texto(dados, "descricao", arquivo=arquivo) or "",
        system_prompt=instrucoes,
        extra_prompts=_lista_de_texto(dados, "instrucoes_extra", arquivo=arquivo),
        response_schema=esquema,
        retry_policy=_compilar_tentativas(dados.get("tentativas"), arquivo=arquivo),
        created_at=criado_em,
        created_by=criado_por,
    )
    return agente, llm


def compilar_pipeline(
    dados: dict[str, Any],
    *,
    arquivo: str,
    partition_id: str,
    agentes: dict[tuple[str, int], AgentVersion],
) -> tuple[PipelineVersion, list[LLMConfigVersion]]:
    _recusar_chaves(dados, CHAVES_DE_PIPELINE, arquivo=arquivo, campo="(raiz)")
    pipeline_id = _texto(dados, "pipeline", arquivo=arquivo, obrigatorio=True)
    versao = _inteiro(dados, "versao", arquivo=arquivo, default=1)
    nome = _texto(dados, "nome", arquivo=arquivo) or pipeline_id

    criado_em, criado_por = _metadados(dados, arquivo=arquivo)
    canais = _compilar_canais(dados.get("estado"), arquivo=arquivo)
    try:
        validar_canais(canais)
    except ValueError as erro:
        raise ErroDeAutoria(
            arquivo=arquivo, campo="estado", problema=str(erro), correcao=None
        ) from erro

    declarados = dados.get("estados")
    if not isinstance(declarados, list) or not declarados:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="estados",
            problema="a pipeline precisa declarar pelo menos um estado",
            correcao="estados:\n  - estado: primeiro\n    tipo: agente\n    agente: meu_agente@1",
        )

    nomes = [_nome_do_estado(item, arquivo=arquivo, indice=i) for i, item in enumerate(declarados)]
    if len(nomes) != len(set(nomes)):
        repetidos = sorted({nome for nome in nomes if nomes.count(nome) > 1})
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="estados",
            problema=f"nome de estado repetido: {', '.join(repetidos)}",
            correcao="cada estado precisa de um nome único",
        )
    conhecidos = set(nomes)

    nodes: list[NodeVersion] = []
    arestas: list[PipelineEdge] = []
    llms_extra: list[LLMConfigVersion] = []
    for item in declarados:
        node, saidas, llm = _compilar_estado(
            item,
            arquivo=arquivo,
            partition_id=partition_id,
            pipeline_id=pipeline_id,
            pipeline_versao=versao,
            agentes=agentes,
            canais=canais,
            conhecidos=conhecidos,
            criado_em=criado_em,
            criado_por=criado_por,
        )
        nodes.append(node)
        arestas.extend(saidas)
        if llm is not None:
            llms_extra.append(llm)

    inicial = _texto(dados, "inicial", arquivo=arquivo) or nomes[0]
    if inicial not in conhecidos:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="inicial",
            problema=f"estado inicial {inicial!r} não existe",
            correcao=f"estados declarados: {', '.join(nomes)}",
        )
    finais = [node.name for node in nodes if node.node_kind is NodeKind.FINAL]
    if not finais:
        finais = [nome for nome in nomes if not any(a.source == nome for a in arestas)]
    if not finais:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="estados",
            problema="a pipeline não tem estado final",
            correcao="declare um estado com tipo: final e um desfecho",
        )

    definicao = PipelineVersion(
        partition_id=partition_id,
        pipeline_id=pipeline_id,
        version=versao,
        name=nome,
        kind=_derivar_kind(nodes, arestas),
        nodes=nodes,
        edges=arestas,
        entry_nodes=[inicial],
        finish_nodes=finais,
        join_policies={},
        limits=_compilar_orcamento(dados.get("orcamento"), arquivo=arquivo),
        state_channels=canais,
        input_schema=_compilar_entrada(dados.get("entrada"), arquivo=arquivo),
        created_at=criado_em,
        created_by=criado_por,
    )
    return definicao, llms_extra


def _compilar_estado(
    item: Any,
    *,
    arquivo: str,
    partition_id: str,
    pipeline_id: str,
    pipeline_versao: int,
    agentes: dict[tuple[str, int], AgentVersion],
    canais: list[StateChannel],
    conhecidos: set[str],
    criado_em: datetime,
    criado_por: str,
) -> tuple[NodeVersion, list[PipelineEdge], LLMConfigVersion | None]:
    if not isinstance(item, dict):
        raise ErroDeAutoria(
            arquivo=arquivo, campo="estados", problema=f"estado inválido: {item!r}"
        )
    nome = str(item["estado"])
    campo = f"estados.{nome}"
    _recusar_chaves(item, CHAVES_DE_ESTADO, arquivo=arquivo, campo=campo)

    tipo_bruto = _texto(item, "tipo", arquivo=arquivo) or "agente"
    if tipo_bruto not in TIPOS_IMPLEMENTADOS:
        try:
            NodeKind(tipo_bruto)
        except ValueError:
            aceitos = ", ".join(sorted(TIPOS_IMPLEMENTADOS))
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.tipo",
                problema=f"tipo desconhecido: {tipo_bruto!r}",
                correcao=f"tipos disponíveis: {aceitos}",
            ) from None
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=f"{campo}.tipo",
            problema=f"o tipo {tipo_bruto!r} ainda não está implementado",
            correcao=f"tipos disponíveis nesta versão: {', '.join(sorted(TIPOS_IMPLEMENTADOS))}",
        )
    tipo = NodeKind(tipo_bruto)

    nomes_de_canal = [canal.name for canal in canais]
    le = _lista_de_texto(item, "le", arquivo=arquivo)
    _validar_leituras(le, nomes_de_canal, arquivo=arquivo, campo=f"{campo}.le")
    escreve = _texto(item, "escreve", arquivo=arquivo)
    if escreve is not None and escreve not in nomes_de_canal:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=f"{campo}.escreve",
            problema=f"canal {escreve!r} não foi declarado",
            correcao="declare o canal em estado:, ou use um destes: "
            + (", ".join(nomes_de_canal) or "nenhum"),
        )

    visitas = item.get("visitas_maximas")
    escape = None
    if visitas is not None:
        excedeu = item.get("ao_exceder_visitas")
        if not isinstance(excedeu, dict) or not excedeu.get("ir_para"):
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.ao_exceder_visitas",
                problema="falta dizer para onde ir quando as visitas esgotarem",
                correcao="ao_exceder_visitas: {ir_para: recusado, porque: não convergiu}",
            )
        escape = str(excedeu["ir_para"])
        if escape not in conhecidos:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.ao_exceder_visitas.ir_para",
                problema=f"estado {escape!r} não existe",
                correcao=f"estados declarados: {', '.join(sorted(conhecidos))}",
            )

    agente_id: str | None = None
    agente_versao: int | None = None
    llm_override: LLMConfigVersion | None = None
    llm_id: str | None = None
    llm_versao: int | None = None
    if tipo is NodeKind.AGENTE:
        referencia = _texto(item, "agente", arquivo=arquivo, obrigatorio=True, campo=campo)
        agente_id, agente_versao = _referencia(referencia, arquivo=arquivo, campo=f"{campo}.agente")
        agente = agentes.get((agente_id, agente_versao))
        if agente is None:
            disponiveis = ", ".join(sorted(f"{a}@{v}" for a, v in agentes)) or "nenhum"
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.agente",
                problema=f"agente {referencia!r} não encontrado",
                correcao=f"agentes publicados: {disponiveis}",
            )
        if "llm" in item:
            llm_override = _compilar_llm(
                item["llm"],
                arquivo=arquivo,
                campo=f"{campo}.llm",
                llm_id=f"{pipeline_id}_{nome}_llm",
                versao=pipeline_versao,
                partition_id=partition_id,
                obrigatorio=True,
                response_schema=agente.response_schema,
            )
            assert llm_override is not None
            llm_id, llm_versao = llm_override.llm_config_id, llm_override.version
        else:
            llm_id, llm_versao = f"{agente_id}_llm", agente_versao

    expressao = _texto(item, "expressao", arquivo=arquivo)
    if tipo is NodeKind.VERIFICACAO:
        if not expressao:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.expressao",
                problema="verificacao precisa de uma expressão",
                correcao='por exemplo: expressao: "parecer.aprovado == true"',
            )
        _validar_expressao(
            expressao, nomes_de_canal, arquivo=arquivo, campo=f"{campo}.expressao"
        )
        if not escreve:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.escreve",
                problema="verificacao precisa dizer em que canal grava o resultado",
                correcao="escreve: decisao (e declare decisao em estado:)",
            )

    node = NodeVersion(
        partition_id=partition_id,
        node_id=nome,
        version=pipeline_versao,
        name=nome,
        node_kind=tipo,
        agent_id=agente_id,
        agent_version=agente_versao,
        llm_config_id=llm_id,
        llm_config_version=llm_versao,
        input_policy=(
            "ignore_user" if item.get("ignora_entrada_do_usuario") is True else "include"
        ),
        context_prompt=_texto(item, "contexto", arquivo=arquivo),
        constant_trigger=_texto(item, "gatilho_fixo", arquivo=arquivo),
        timeout_seconds=float(item.get("timeout_segundos", 60)),
        reads=le,
        writes=escreve,
        expression=expressao if tipo is NodeKind.VERIFICACAO else None,
        max_visits=int(visitas) if visitas is not None else None,
        on_visits_exceeded=escape,
        outcome=_texto(item, "desfecho", arquivo=arquivo) if tipo is NodeKind.FINAL else None,
        outcome_message=_texto(item, "mensagem", arquivo=arquivo),
        approval_prompt=_texto(item, "pergunta", arquivo=arquivo),
        # Timestamp fixo: se variasse a cada carga, o checksum da definição mudaria a
        # cada arranque e o seeder recusaria a própria definição.
        created_at=criado_em,
        created_by=criado_por,
    )
    saidas = _compilar_transicoes(
        item,
        nome=nome,
        tipo=tipo,
        escreve=escreve,
        canais=nomes_de_canal,
        conhecidos=conhecidos,
        arquivo=arquivo,
        campo=campo,
    )
    return node, saidas, llm_override


def _compilar_transicoes(
    item: dict[str, Any],
    *,
    nome: str,
    tipo: NodeKind,
    escreve: str | None,
    canais: list[str],
    conhecidos: set[str],
    arquivo: str,
    campo: str,
) -> list[PipelineEdge]:
    if tipo is NodeKind.FINAL:
        if item.get("vai_para") or item.get("saidas"):
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=campo,
                problema="estado final não tem transição de saída",
                correcao="remova vai_para/saidas deste estado",
            )
        return []

    def destino(valor: Any, onde: str) -> str:
        alvo = str(valor)
        if alvo not in conhecidos:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=onde,
                problema=f"estado {alvo!r} não existe",
                correcao=f"estados declarados: {', '.join(sorted(conhecidos))}",
            )
        return alvo

    saidas = item.get("saidas")
    if saidas is not None:
        if not isinstance(saidas, dict):
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.saidas",
                problema="saidas precisa ser um mapa com verdadeiro e falso",
                correcao="saidas:\n  verdadeiro: {ir_para: aprovado}\n  falso: {ir_para: recusado}",
            )
        if tipo is not NodeKind.VERIFICACAO:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.saidas",
                problema="saidas só existe em estado do tipo verificacao",
                correcao="use vai_para com se/senao neste estado",
            )
        desconhecidas = sorted(set(saidas) - {"verdadeiro", "falso"})
        if desconhecidas:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.saidas",
                problema=f"chave desconhecida: {', '.join(desconhecidas)}",
                correcao="use apenas verdadeiro e falso",
            )
        arestas: list[PipelineEdge] = []
        if "verdadeiro" in saidas:
            alvo = destino(
                _ir_para(saidas["verdadeiro"], arquivo=arquivo, campo=f"{campo}.saidas.verdadeiro"),
                f"{campo}.saidas.verdadeiro",
            )
            arestas.append(
                PipelineEdge(
                    source=nome,
                    target=alvo,
                    condition=RouteCondition(expression=f"{escreve}.resultado == true"),
                )
            )
        if "falso" in saidas:
            alvo = destino(
                _ir_para(saidas["falso"], arquivo=arquivo, campo=f"{campo}.saidas.falso"),
                f"{campo}.saidas.falso",
            )
            arestas.append(PipelineEdge(source=nome, target=alvo))
        return arestas

    vai_para = item.get("vai_para")
    if vai_para is None:
        return []
    if isinstance(vai_para, str):
        return [PipelineEdge(source=nome, target=destino(vai_para, f"{campo}.vai_para"))]
    if not isinstance(vai_para, list):
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=f"{campo}.vai_para",
            problema=f"transição inválida: {vai_para!r}",
            correcao="use um nome de estado, ou uma lista de {se, para} terminando em {senao}",
        )
    arestas = []
    vistos_senao = False
    for indice, ramo in enumerate(vai_para):
        onde = f"{campo}.vai_para[{indice}]"
        if not isinstance(ramo, dict):
            raise ErroDeAutoria(
                arquivo=arquivo, campo=onde, problema=f"ramo inválido: {ramo!r}"
            )
        if "senao" in ramo:
            if vistos_senao:
                raise ErroDeAutoria(
                    arquivo=arquivo,
                    campo=onde,
                    problema="só pode existir um senao",
                    correcao="o senao é o destino quando nenhuma condição casa",
                )
            vistos_senao = True
            arestas.append(
                PipelineEdge(source=nome, target=destino(ramo["senao"], onde))
            )
            continue
        if "se" not in ramo or "para" not in ramo:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=onde,
                problema="o ramo precisa de se e para",
                correcao='- se: "parecer.aprovado == true"\n  para: aprovado',
            )
        _validar_expressao(str(ramo["se"]), canais, arquivo=arquivo, campo=f"{onde}.se")
        arestas.append(
            PipelineEdge(
                source=nome,
                target=destino(ramo["para"], onde),
                condition=RouteCondition(expression=str(ramo["se"])),
            )
        )
    return arestas


def _ir_para(valor: Any, *, arquivo: str, campo: str) -> Any:
    if isinstance(valor, str):
        return valor
    if isinstance(valor, dict) and "ir_para" in valor:
        return valor["ir_para"]
    raise ErroDeAutoria(
        arquivo=arquivo,
        campo=campo,
        problema=f"destino inválido: {valor!r}",
        correcao="use {ir_para: nome_do_estado}",
    )


def _compilar_llm(
    dados: Any,
    *,
    arquivo: str,
    campo: str,
    llm_id: str,
    versao: int,
    partition_id: str,
    obrigatorio: bool,
    response_schema: dict[str, Any] | None = None,
) -> LLMConfigVersion | None:
    if dados is None:
        if not obrigatorio:
            return None
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema="falta o bloco llm",
            correcao="llm:\n  provedor: anthropic\n  modelo: claude-haiku-4-5-20251001\n"
            "  credencial: env://CLAUDE_API_KEY",
        )
    if not isinstance(dados, dict):
        raise ErroDeAutoria(arquivo=arquivo, campo=campo, problema="llm precisa ser um mapa")
    _recusar_chaves(dados, CHAVES_DE_LLM, arquivo=arquivo, campo=campo)
    provedor = _texto(dados, "provedor", arquivo=arquivo, obrigatorio=True, campo=campo)
    modelo = _texto(dados, "modelo", arquivo=arquivo, obrigatorio=True, campo=campo)
    parametros = dict(dados.get("parametros") or {})
    if provedor == "ollama" and response_schema:
        # Saída estruturada do Ollama é declarada no parâmetro `format`. Fazer isto na
        # compilação mantém o valor dentro do checksum, em lugar de injetá-lo na
        # montagem do grafo — onde escapava da definição publicada.
        parametros.setdefault("format", response_schema)
    try:
        return LLMConfigVersion(
            partition_id=partition_id,
            llm_config_id=llm_id,
            version=versao,
            name=llm_id,
            provider=provedor,
            model=modelo,
            endpoint=_texto(dados, "endpoint", arquivo=arquivo),
            credential_ref=_texto(dados, "credencial", arquivo=arquivo),
            temperature=dados.get("temperatura"),
            max_tokens=dados.get("tokens_maximos"),
            timeout_seconds=float(dados.get("timeout_segundos", 60)),
            parameters=parametros,
            created_at=EPOCA,
            created_by="yaml-seed",
        )
    except ValueError as erro:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema=str(erro),
            correcao="use credencial: env://NOME_DA_VARIAVEL em lugar de segredo em texto",
        ) from erro


def _compilar_tentativas(dados: Any, *, arquivo: str) -> RetryPolicy:
    if dados is None:
        return RetryPolicy()
    if isinstance(dados, int):
        return RetryPolicy(max_attempts=dados)
    if not isinstance(dados, dict):
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="tentativas",
            problema=f"valor inválido: {dados!r}",
            correcao="tentativas:\n  maximo: 2\n  repetir_em: [json_invalido, schema_invalido]",
        )
    desconhecidas = sorted(set(dados) - {"maximo", "repetir_em"})
    if desconhecidas:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="tentativas",
            problema=f"chave desconhecida: {', '.join(desconhecidas)}",
            correcao="chaves aceitas: maximo, repetir_em",
        )
    motivos: set[str] = set()
    for bruto in dados.get("repetir_em") or []:
        traduzido = MOTIVOS_DE_RETENTATIVA.get(str(bruto))
        if traduzido is None:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo="tentativas.repetir_em",
                problema=f"motivo desconhecido: {bruto!r}",
                correcao=f"motivos aceitos: {', '.join(sorted(MOTIVOS_DE_RETENTATIVA))}",
            )
        motivos.add(traduzido)
    if motivos:
        return RetryPolicy(max_attempts=int(dados.get("maximo", 1)), retry_on=motivos)
    return RetryPolicy(max_attempts=int(dados.get("maximo", 1)))


def _compilar_canais(dados: Any, *, arquivo: str) -> list[StateChannel]:
    if dados is None:
        return []
    if not isinstance(dados, dict):
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="estado",
            problema="estado precisa ser um mapa de canal para configuração",
            correcao="estado:\n  produto: {tipo: objeto, reducer: substitui}",
        )
    canais: list[StateChannel] = []
    for nome, config in dados.items():
        campo = f"estado.{nome}"
        if config is None:
            canais.append(StateChannel(name=str(nome)))
            continue
        if isinstance(config, str):
            canais.append(_canal(str(nome), {"tipo": config}, arquivo=arquivo, campo=campo))
            continue
        if not isinstance(config, dict):
            raise ErroDeAutoria(
                arquivo=arquivo, campo=campo, problema=f"configuração inválida: {config!r}"
            )
        canais.append(_canal(str(nome), config, arquivo=arquivo, campo=campo))
    return canais


def _canal(nome: str, config: dict[str, Any], *, arquivo: str, campo: str) -> StateChannel:
    desconhecidas = sorted(set(config) - {"tipo", "reducer"})
    if desconhecidas:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema=f"chave desconhecida: {', '.join(desconhecidas)}",
            correcao="chaves aceitas: tipo, reducer",
        )
    try:
        return StateChannel(
            name=nome,
            type=ChannelType(config.get("tipo", "objeto")),
            reducer=ChannelReducer(config.get("reducer", "substitui")),
        )
    except ValueError as erro:
        tipos = ", ".join(item.value for item in ChannelType)
        reducers = ", ".join(item.value for item in ChannelReducer)
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema=str(erro),
            correcao=f"tipos: {tipos}. reducers: {reducers}",
        ) from erro


def _compilar_orcamento(dados: Any, *, arquivo: str) -> PipelineLimits:
    if dados is None:
        return PipelineLimits()
    if not isinstance(dados, dict):
        raise ErroDeAutoria(
            arquivo=arquivo, campo="orcamento", problema="orcamento precisa ser um mapa"
        )
    aceitas = {"duracao_maxima_segundos", "tokens_maximos", "passos_maximos", "ao_exceder"}
    desconhecidas = sorted(set(dados) - aceitas)
    if desconhecidas:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="orcamento",
            problema=f"chave desconhecida: {', '.join(desconhecidas)}",
            correcao=f"chaves aceitas: {', '.join(sorted(aceitas))}",
        )
    argumentos: dict[str, Any] = {}
    if "passos_maximos" in dados:
        argumentos["max_iterations"] = int(dados["passos_maximos"])
    if "duracao_maxima_segundos" in dados:
        argumentos["max_duration_seconds"] = float(dados["duracao_maxima_segundos"])
    if "tokens_maximos" in dados:
        argumentos["max_total_tokens"] = int(dados["tokens_maximos"])
    return PipelineLimits(**argumentos)


def _compilar_entrada(dados: Any, *, arquivo: str) -> dict[str, Any] | None:
    if dados is None:
        return None
    if not isinstance(dados, dict) or "campos" not in dados:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo="entrada",
            problema="entrada precisa da chave campos",
            correcao="entrada:\n  campos:\n    briefing: {tipo: texto, min_tamanho: 20}",
        )
    return compilar_saida(dados["campos"], arquivo=arquivo)


def _derivar_kind(nodes: list[NodeVersion], arestas: list[PipelineEdge]) -> PipelineKind:
    """``kind`` deixa de ser escrito à mão e passa a ser consequência da forma do grafo."""
    agentes = [node for node in nodes if node.node_kind is NodeKind.AGENTE]
    if len(nodes) == 1 and not arestas:
        return PipelineKind.SINGLE_NODE
    if len(agentes) == len(nodes) and all(edge.condition is None for edge in arestas):
        origens = [edge.source for edge in arestas]
        if len(origens) == len(set(origens)) == len(nodes) - 1:
            return PipelineKind.CHAIN
    return PipelineKind.GRAPH


def _validar_expressao(
    fonte: str, canais: list[str], *, arquivo: str, campo: str
) -> None:
    try:
        Expressao.compilar(fonte, raizes=raizes_validas(canais))
    except ExpressaoInvalida as erro:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema=str(erro),
            correcao="a expressão aceita ==, !=, >, >=, <, <=, in, and, or, not "
            "sobre canais, entrada, resposta, visitas e uso",
        ) from erro


def _validar_leituras(
    leituras: list[str], canais: list[str], *, arquivo: str, campo: str
) -> None:
    raizes = raizes_validas(canais)
    for leitura in leituras:
        nome = leitura.split(":", 1)[0].split(".", 1)[0].strip()
        if nome not in raizes:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=campo,
                problema=f"{nome!r} não é um canal nem uma raiz conhecida",
                correcao=f"disponíveis: {', '.join(sorted(raizes))}",
            )


def _nome_do_estado(item: Any, *, arquivo: str, indice: int) -> str:
    if not isinstance(item, dict) or not item.get("estado"):
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=f"estados[{indice}]",
            problema="falta a chave estado com o nome",
            correcao="- estado: nome_do_estado\n    tipo: agente",
        )
    return str(item["estado"])


def _referencia(valor: str, *, arquivo: str, campo: str) -> tuple[str, int]:
    identificador, separador, versao = valor.rpartition("@")
    if not separador or not versao.isdigit():
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema=f"referência inválida: {valor!r}",
            correcao="use nome@versao, por exemplo avaliador@1",
        )
    return identificador, int(versao)


def _metadados(dados: dict[str, Any], *, arquivo: str) -> tuple[datetime, str]:
    bruto = dados.get("criado_em")
    if bruto is None:
        criado_em = EPOCA
    elif isinstance(bruto, datetime):
        criado_em = bruto if bruto.tzinfo else bruto.replace(tzinfo=UTC)
    else:
        try:
            analisado = datetime.fromisoformat(str(bruto).replace("Z", "+00:00"))
        except ValueError as erro:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo="criado_em",
                problema=f"data inválida: {bruto!r}",
                correcao="use o formato ISO, por exemplo 2026-08-21T12:00:00Z",
            ) from erro
        criado_em = analisado if analisado.tzinfo else analisado.replace(tzinfo=UTC)
    return criado_em, str(dados.get("criado_por") or "yaml-seed")


def _recusar_chaves(
    dados: dict[str, Any], aceitas: frozenset[str], *, arquivo: str, campo: str
) -> None:
    desconhecidas = sorted(set(dados) - aceitas)
    if desconhecidas:
        raise ErroDeAutoria(
            arquivo=arquivo,
            campo=campo,
            problema=f"chave desconhecida: {', '.join(desconhecidas)}",
            correcao=f"chaves aceitas: {', '.join(sorted(aceitas))}",
        )


def _texto(
    dados: dict[str, Any],
    chave: str,
    *,
    arquivo: str,
    obrigatorio: bool = False,
    campo: str | None = None,
) -> str | None:
    valor = dados.get(chave)
    if valor is None or (isinstance(valor, str) and not valor.strip()):
        if obrigatorio:
            raise ErroDeAutoria(
                arquivo=arquivo,
                campo=f"{campo}.{chave}" if campo else chave,
                problema="campo obrigatório ausente",
            )
        return None
    return str(valor).strip() if isinstance(valor, str) else str(valor)


def _inteiro(dados: dict[str, Any], chave: str, *, arquivo: str, default: int) -> int:
    valor = dados.get(chave, default)
    try:
        return int(valor)
    except (TypeError, ValueError) as erro:
        raise ErroDeAutoria(
            arquivo=arquivo, campo=chave, problema=f"precisa ser um número: {valor!r}"
        ) from erro


def _lista_de_texto(dados: dict[str, Any], chave: str, *, arquivo: str) -> list[str]:
    valor = dados.get(chave)
    if valor is None:
        return []
    if isinstance(valor, str):
        return [valor]
    if not isinstance(valor, list):
        raise ErroDeAutoria(
            arquivo=arquivo, campo=chave, problema=f"precisa ser uma lista: {valor!r}"
        )
    return [str(item) for item in valor]
