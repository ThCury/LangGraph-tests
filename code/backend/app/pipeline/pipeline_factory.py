"""Construção validada de node único, chain e grafos LangGraph."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from langchain_core.messages import BaseMessage, HumanMessage
from langchain_core.runnables import RunnableLambda
from langgraph.graph import END, START, StateGraph

from app.domain import (
    JoinPolicy,
    PipelineEdge,
    PipelineKind,
    PipelineLimits,
    PipelineVersion,
    RouteCondition,
    StateChannel,
    TokenUsage,
    utc_now,
)
from app.node import EstadoDeExecucao, Node, NodeState
from app.routing import (
    condicao_satisfeita,
    escopo_a_partir_do_estado,
    estado_por_nome,
    redirecionar_por_visitas,
)
from app.state import StateFactory, valores_iniciais


class PipelineIterationLimitError(RuntimeError):
    """The graph reached its configured safety limit before a valid exit."""


@dataclass(frozen=True)
class Pipeline:
    definition: PipelineVersion
    nodes: tuple[Node, ...]
    compiled: Any
    routers: Mapping[str, Callable[[NodeState], str]] | None = None

    def snapshot(self) -> dict[str, Any]:
        """Snapshot completo e sem credenciais para vincular a uma execução."""
        llms = []
        seen_llms: set[tuple[str, int]] = set()
        agents = []
        seen_agents: set[tuple[str, int]] = set()
        for node in self.nodes:
            if node.llm_config is None or node.agent is None:
                continue
            llm_key = (node.llm_config.llm_config_id, node.llm_config.version)
            if llm_key not in seen_llms:
                llm = node.llm_config.model_dump(mode="json", exclude={"credential_ref"})
                llm["credential_ref"] = node.llm_config.credential_ref
                llms.append(llm)
                seen_llms.add(llm_key)
            agent_key = (node.agent.agent_id, node.agent.version)
            if agent_key not in seen_agents:
                agents.append(node.agent.model_dump(mode="json"))
                seen_agents.add(agent_key)
        return {
            "pipeline": self.definition.model_dump(mode="json"),
            "agents": agents,
            "llm_configs": llms,
        }

    def invoke(
        self,
        value: str | Mapping[str, Any],
        *,
        pipeline_run_id: UUID | None = None,
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        state = _initial_state(value, pipeline_run_id, self.definition)
        runtime_config = dict(config or {})
        runtime_config.setdefault(
            "recursion_limit",
            max(10, self.definition.limits.max_iterations * max(1, len(self.definition.nodes)) + 2),
        )
        return self.compiled.invoke(state, config=runtime_config)

    def stream(
        self,
        value: str | Mapping[str, Any],
        *,
        pipeline_run_id: UUID | None = None,
        config: dict[str, Any] | None = None,
        **kwargs: Any,
    ):
        state = _initial_state(value, pipeline_run_id, self.definition)
        runtime_config = dict(config or {})
        runtime_config.setdefault(
            "recursion_limit",
            max(10, self.definition.limits.max_iterations * max(1, len(self.definition.nodes)) + 2),
        )
        return self.compiled.stream(state, config=runtime_config, **kwargs)

    async def ainvoke(
        self,
        value: str | Mapping[str, Any],
        *,
        pipeline_run_id: UUID | None = None,
        config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        state = _initial_state(value, pipeline_run_id, self.definition)
        runtime_config = dict(config or {})
        runtime_config.setdefault(
            "recursion_limit",
            max(10, self.definition.limits.max_iterations * max(1, len(self.nodes)) + 2),
        )
        return await self.compiled.ainvoke(state, config=runtime_config)

    def astream(
        self,
        value: str | Mapping[str, Any],
        *,
        pipeline_run_id: UUID | None = None,
        config: dict[str, Any] | None = None,
        **kwargs: Any,
    ):
        state = _initial_state(value, pipeline_run_id, self.definition)
        runtime_config = dict(config or {})
        runtime_config.setdefault(
            "recursion_limit",
            max(10, self.definition.limits.max_iterations * max(1, len(self.nodes)) + 2),
        )
        return self.compiled.astream(state, config=runtime_config, **kwargs)


class PipelineFactory:
    @classmethod
    def create_node(
        cls,
        node: Node,
        *,
        pipeline_id: str | None = None,
        version: int = 1,
        limits: PipelineLimits | None = None,
    ) -> Pipeline:
        return cls.create_graph(
            nodes=[node],
            edges=[],
            entry_nodes=[node.name],
            finish_nodes=[node.name],
            pipeline_id=pipeline_id or f"{node.name}_pipeline",
            version=version,
            kind=PipelineKind.SINGLE_NODE,
            limits=limits or PipelineLimits(max_iterations=1),
        )

    @classmethod
    def create_chain(
        cls,
        nodes: Sequence[Node],
        *,
        pipeline_id: str = "chain_pipeline",
        version: int = 1,
        limits: PipelineLimits | None = None,
    ) -> Pipeline:
        cls._validate_nodes(nodes)
        edges = [
            PipelineEdge(source=nodes[index].name, target=nodes[index + 1].name)
            for index in range(len(nodes) - 1)
        ]
        return cls.create_graph(
            nodes=nodes,
            edges=edges,
            entry_nodes=[nodes[0].name],
            finish_nodes=[nodes[-1].name],
            pipeline_id=pipeline_id,
            version=version,
            kind=PipelineKind.CHAIN,
            limits=limits,
        )

    @classmethod
    def create_graph(
        cls,
        *,
        nodes: Sequence[Node],
        edges: Sequence[PipelineEdge | tuple[str, str]],
        entry_nodes: Sequence[str],
        finish_nodes: Sequence[str],
        pipeline_id: str = "graph_pipeline",
        name: str | None = None,
        version: int = 1,
        kind: PipelineKind = PipelineKind.GRAPH,
        limits: PipelineLimits | None = None,
        routers: Mapping[str, Callable[[NodeState], str]] | None = None,
        join_policies: Mapping[str, JoinPolicy | str] | None = None,
        state_channels: Sequence[StateChannel] = (),
    ) -> Pipeline:
        cls._validate_nodes(nodes)
        normalized_edges = [
            edge if isinstance(edge, PipelineEdge) else PipelineEdge(source=edge[0], target=edge[1])
            for edge in edges
        ]
        effective_limits = limits or PipelineLimits()
        normalized_join_policies = {
            target: JoinPolicy(policy) for target, policy in (join_policies or {}).items()
        }
        cls._validate_graph(
            nodes,
            normalized_edges,
            entry_nodes,
            finish_nodes,
            effective_limits,
            routers or {},
            normalized_join_policies,
        )
        definition = PipelineVersion(
            partition_id=nodes[0].definition.partition_id,
            pipeline_id=pipeline_id,
            version=version,
            name=name or pipeline_id,
            kind=kind,
            nodes=[node.definition for node in nodes],
            edges=normalized_edges,
            entry_nodes=list(entry_nodes),
            finish_nodes=list(finish_nodes),
            join_policies=normalized_join_policies,
            limits=effective_limits,
            state_channels=list(state_channels),
        )

        all_join_targets = {
            target
            for target, policy in normalized_join_policies.items()
            if policy is JoinPolicy.ALL
        }
        any_join_targets = {
            target
            for target, policy in normalized_join_policies.items()
            if policy is JoinPolicy.ANY
        }
        graph = StateGraph(StateFactory.construir(definition.state_channels))
        for node in nodes:
            sync_action = node.action
            async_action = node.async_action
            if node.name in all_join_targets:
                sync_action = _guard_join_action(sync_action)
                async_action = _guard_join_async_action(async_action)
            elif node.name in any_join_targets:
                sync_action = _guard_any_join_action(node.name, sync_action)
                async_action = _guard_any_join_async_action(node.name, async_action)
            graph.add_node(
                node.name,
                RunnableLambda(sync_action, afunc=async_action),
            )

        outgoing_edges: dict[str, list[PipelineEdge]] = defaultdict(list)
        for edge in normalized_edges:
            outgoing_edges[edge.source].append(edge)

        all_join_edges = {
            (edge.source, edge.target)
            for edge in normalized_edges
            if edge.target in all_join_targets
        }

        conditional = {
            source: source_edges
            for source, source_edges in outgoing_edges.items()
            if any(edge.condition is not None for edge in source_edges)
        }

        def _com_escapes(alvos: Sequence[str]) -> dict[str, str]:
            """Amplia o mapa de destinos com os estados de escape por visita.

            Sem isto, uma transição redirecionada por ``visitas_maximas`` apontaria para
            um destino ausente do ``path_map`` e o LangGraph levantaria erro em runtime.
            """
            mapa = {alvo: alvo for alvo in alvos}
            for alvo in alvos:
                estado = estado_por_nome(definition, alvo)
                escape = estado.on_visits_exceeded if estado else None
                if escape:
                    mapa[escape] = escape
            return mapa

        for source, declared_source_edges in outgoing_edges.items():
            source_edges = [
                edge
                for edge in declared_source_edges
                if (edge.source, edge.target) not in all_join_edges
            ]
            if not source_edges:
                continue
            if source in conditional or source in (routers or {}):
                continue
            if len(source_edges) == 1:
                target = source_edges[0].target
                graph.add_conditional_edges(
                    source,
                    _guarded_route(target, source, definition),
                    {**_com_escapes([target]), "__end__": END},
                )
            else:
                targets = [edge.target for edge in source_edges]
                graph.add_conditional_edges(
                    source,
                    _guarded_fanout(targets, source, definition),
                    {**_com_escapes(targets), "__end__": END},
                )

        for target in all_join_targets:
            sources = [edge.source for edge in normalized_edges if edge.target == target]
            graph.add_edge(sources, target)

        for source, route in (routers or {}).items():
            targets = {
                edge.target: edge.target
                for edge in normalized_edges
                if edge.source == source
            }
            targets["__end__"] = END
            graph.add_conditional_edges(
                source,
                _guard_router(source, route, effective_limits.max_iterations),
                targets,
            )

        for source, source_edges in conditional.items():
            if source in (routers or {}):
                continue
            path_map = _com_escapes([edge.target for edge in source_edges])
            path_map["__end__"] = END
            graph.add_conditional_edges(
                source,
                _condition_router(source_edges, effective_limits.max_iterations, definition),
                path_map,
            )

        graph.add_conditional_edges(
            START,
            _entry_router(entry_nodes),
            {
                **{node_name: node_name for node_name in entry_nodes},
                **{node.name: node.name for node in nodes},
                "__end__": END,
            },
        )
        outgoing = set(outgoing_edges)
        for node_name in finish_nodes:
            if node_name not in conditional and node_name not in (routers or {}):
                graph.add_edge(node_name, END)
            elif node_name not in outgoing:
                graph.add_edge(node_name, END)

        return Pipeline(
            definition=definition,
            nodes=tuple(nodes),
            compiled=graph.compile(),
            routers=dict(routers or {}),
        )

    @staticmethod
    def _validate_nodes(nodes: Sequence[Node]) -> None:
        if not nodes:
            raise ValueError("A pipeline precisa de pelo menos um node")
        names = [node.name for node in nodes]
        if len(names) != len(set(names)):
            raise ValueError("Cada node da pipeline precisa ter um nome único")
        node_ids = [node.definition.node_id for node in nodes]
        if len(node_ids) != len(set(node_ids)):
            raise ValueError("Cada node da pipeline precisa ter um node_id único")

    @classmethod
    def _validate_graph(
        cls,
        nodes: Sequence[Node],
        edges: Sequence[PipelineEdge],
        entry_nodes: Sequence[str],
        finish_nodes: Sequence[str],
        limits: PipelineLimits,
        routers: Mapping[str, Callable[[NodeState], str]],
        join_policies: Mapping[str, JoinPolicy],
    ) -> None:
        known = {node.name for node in nodes}
        # Um estado com visitas_maximas cria transições implícitas: toda aresta que
        # aponta para ele também pode desviar para o seu estado de escape. Sem
        # considerá-las, o escape parece inalcançável e o ciclo parece sem saída.
        escapes = {
            node.name: node.definition.on_visits_exceeded
            for node in nodes
            if node.definition.max_visits is not None and node.definition.on_visits_exceeded
        }
        implicitas = [
            PipelineEdge(source=edge.source, target=escapes[edge.target])
            for edge in edges
            if edge.target in escapes
        ]
        efetivas = [*edges, *implicitas]
        referenced = set(entry_nodes) | set(finish_nodes)
        referenced |= {edge.source for edge in efetivas} | {edge.target for edge in efetivas}
        referenced |= set(routers)
        unknown = referenced - known
        if unknown:
            raise ValueError(f"Nodes não registrados: {', '.join(sorted(unknown))}")
        if not entry_nodes or not finish_nodes:
            raise ValueError("A pipeline precisa declarar nodes iniciais e finais")
        unknown_join_targets = set(join_policies) - known
        if unknown_join_targets:
            raise ValueError(
                "Políticas de junção apontam para nodes não registrados: "
                + ", ".join(sorted(unknown_join_targets))
            )
        incoming: dict[str, list[PipelineEdge]] = defaultdict(list)
        for edge in edges:
            incoming[edge.target].append(edge)
        for target, policy in join_policies.items():
            if policy is not JoinPolicy.ALL:
                continue
            target_edges = incoming[target]
            if len({edge.source for edge in target_edges}) < 2:
                raise ValueError(
                    f"Junção all em {target} exige pelo menos dois predecessores"
                )
            if any(edge.condition is not None for edge in target_edges):
                raise ValueError(
                    f"Junção all em {target} não aceita entradas condicionais; "
                    "use uma barreira explícita antes da junção"
                )
            routed_sources = {edge.source for edge in target_edges} & set(routers)
            if routed_sources:
                raise ValueError(
                    f"Junção all em {target} não aceita predecessores com router: "
                    + ", ".join(sorted(routed_sources))
                )
        reachable = _reachable(set(entry_nodes), efetivas)
        unreachable = known - reachable
        if unreachable:
            raise ValueError(f"Nodes inalcançáveis: {', '.join(sorted(unreachable))}")
        if not (set(finish_nodes) & reachable):
            raise ValueError("Nenhum node final é alcançável")
        cycles = _cycles(known, efetivas)
        grouped: dict[str, list[PipelineEdge]] = defaultdict(list)
        for edge in edges:
            grouped[edge.source].append(edge)
        for source, source_edges in grouped.items():
            if source in routers:
                continue
            conditional_count = sum(edge.condition is not None for edge in source_edges)
            fallback_count = len(source_edges) - conditional_count
            if conditional_count and fallback_count > 1:
                raise ValueError(
                    f"Node {source} possui mais de uma rota fallback incondicional"
                )
        for cycle in cycles:
            if not _cycle_has_controlled_exit(cycle, efetivas, set(routers)):
                path = " -> ".join([*sorted(cycle), sorted(cycle)[0]])
                raise ValueError(f"Ciclo sem condição de saída: {path}")
        if cycles and limits.max_iterations < 1:
            raise ValueError("Ciclos exigem max_iterations positivo")


def _initial_state(
    value: str | Mapping[str, Any],
    pipeline_run_id: UUID | None,
    definition: PipelineVersion,
) -> dict[str, Any]:
    if isinstance(value, str):
        user_input = value
        supplied: dict[str, Any] = {}
    else:
        supplied = dict(value)
        user_input = supplied.get("user_input") or supplied.get("prompt")
        if user_input is None and supplied.get("messages"):
            last = supplied["messages"][-1]
            user_input = str(last.content) if isinstance(last, BaseMessage) else None
            if isinstance(last, tuple) and len(last) == 2:
                user_input = last[1]
            if isinstance(last, HumanMessage):
                user_input = str(last.content)
        user_input = str(user_input or "")
    run_id = pipeline_run_id or supplied.get("pipeline_run_id")
    if isinstance(run_id, str):
        run_id = UUID(run_id)
    context = dict(supplied.get("context", {}))
    context.setdefault(
        "_node_sequence_index",
        {node.name: index for index, node in enumerate(definition.nodes, start=1)},
    )
    context.setdefault("_node_sequence_count", len(definition.nodes))
    limits = definition.limits
    return {
        **valores_iniciais(definition.state_channels),
        **supplied,
        "user_input": user_input,
        "pipeline_run_id": run_id,
        "messages": supplied.get("messages", supplied.get("previous_messages", [])),
        "responses": supplied.get("responses", []),
        "usage": supplied.get("usage", TokenUsage()),
        "node_visits": supplied.get("node_visits", {}),
        "cancel_requested": bool(supplied.get("cancel_requested", False)),
        "failed": bool(supplied.get("failed", False)),
        "context": context,
        "pipeline_started_at": _started_at(supplied.get("pipeline_started_at")),
        "max_duration_seconds": supplied.get(
            "max_duration_seconds", limits.max_duration_seconds
        ),
        "max_total_tokens": supplied.get("max_total_tokens", limits.max_total_tokens),
        "resume_next_nodes": supplied.get("resume_next_nodes"),
    }


def _condition_router(
    edges: Sequence[PipelineEdge],
    max_iterations: int,
    definition: PipelineVersion | None = None,
):
    fallback_targets = [edge.target for edge in edges if edge.condition is None]

    def route(state: EstadoDeExecucao) -> str:
        source = edges[0].source if edges else ""
        if _stop_routes(state, source):
            return "__end__"
        if sum(state.get("node_visits", {}).values()) >= max_iterations:
            raise PipelineIterationLimitError(
                f"Pipeline excedeu max_iterations={max_iterations}"
            )
        for edge in edges:
            if edge.condition and _matches(state, edge.condition, edge.source):
                return _redirecionar(definition, edge.target, state)
        if fallback_targets:
            return _redirecionar(definition, fallback_targets[0], state)
        return "__end__"

    return route


def _redirecionar(
    definition: PipelineVersion | None, destino: str, state: EstadoDeExecucao
) -> str:
    if definition is None:
        return destino
    return redirecionar_por_visitas(definition, destino, state.get("node_visits", {}))


def _guarded_route(target: str, source: str, definition: PipelineVersion | None = None):
    def route(state: EstadoDeExecucao) -> str:
        if _stop_routes(state, source):
            return "__end__"
        return _redirecionar(definition, target, state)

    return route


def _entry_router(entry_nodes: Sequence[str]):
    def route(state: EstadoDeExecucao) -> str | list[str]:
        resume = state.get("resume_next_nodes")
        if resume is not None:
            return list(resume) if resume else "__end__"
        return list(entry_nodes) if len(entry_nodes) > 1 else entry_nodes[0]

    return route


def _guarded_fanout(
    targets: Sequence[str], source: str, definition: PipelineVersion | None = None
):
    def route(state: EstadoDeExecucao) -> str | list[str]:
        if _stop_routes(state, source):
            return "__end__"
        return [_redirecionar(definition, target, state) for target in targets]

    return route


def _guard_join_action(action: Callable[[NodeState], dict[str, Any]]):
    def guarded(state: EstadoDeExecucao) -> dict[str, Any]:
        if state.get("failed", False) or state.get("cancel_requested", False):
            return {}
        return action(state)

    return guarded


def _guard_join_async_action(action: Callable[[NodeState], Any]):
    async def guarded(state: EstadoDeExecucao) -> dict[str, Any]:
        if state.get("failed", False) or state.get("cancel_requested", False):
            return {}
        return await action(state)

    return guarded


def _guard_any_join_action(
    node_name: str, action: Callable[[NodeState], dict[str, Any]]
):
    def guarded(state: EstadoDeExecucao) -> dict[str, Any]:
        if state.get("node_visits", {}).get(node_name, 0) > 0:
            return {"route": f"__skip_routes__:{node_name}"}
        if state.get("failed", False) or state.get("cancel_requested", False):
            return {}
        return action(state)

    return guarded


def _guard_any_join_async_action(node_name: str, action: Callable[[NodeState], Any]):
    async def guarded(state: EstadoDeExecucao) -> dict[str, Any]:
        if state.get("node_visits", {}).get(node_name, 0) > 0:
            return {"route": f"__skip_routes__:{node_name}"}
        if state.get("failed", False) or state.get("cancel_requested", False):
            return {}
        return await action(state)

    return guarded


def _guard_router(
    source: str, route: Callable[[NodeState], str], max_iterations: int
):
    def guarded(state: EstadoDeExecucao) -> str:
        if _stop_routes(state, source):
            return "__end__"
        if sum(state.get("node_visits", {}).values()) >= max_iterations:
            raise PipelineIterationLimitError(
                f"Pipeline excedeu max_iterations={max_iterations}"
            )
        return route(state)

    return guarded


def _stop_routes(state: NodeState, source: str) -> bool:
    return bool(
        state.get("failed", False)
        or state.get("cancel_requested", False)
        or state.get("route") == f"__skip_routes__:{source}"
    )


def _matches(state: NodeState, condition: RouteCondition, source: str) -> bool:
    """Delega para a decisão compartilhada em ``app.routing``."""
    return condicao_satisfeita(
        condition,
        origem=source,
        respostas=state.get("responses", []),
        escopo=escopo_a_partir_do_estado(state),
        estado_legado=state,
    )


def _started_at(value: Any) -> datetime:
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value or utc_now()


def _reachable(entry: set[str], edges: Sequence[PipelineEdge]) -> set[str]:
    adjacency: dict[str, set[str]] = defaultdict(set)
    for edge in edges:
        adjacency[edge.source].add(edge.target)
    seen = set(entry)
    pending = list(entry)
    while pending:
        current = pending.pop()
        for target in adjacency[current] - seen:
            seen.add(target)
            pending.append(target)
    return seen


def _cycles(nodes: set[str], edges: Sequence[PipelineEdge]) -> list[set[str]]:
    """Return strongly connected components that really contain a cycle."""

    adjacency: dict[str, list[str]] = defaultdict(list)
    for edge in edges:
        adjacency[edge.source].append(edge.target)
    index = 0
    indices: dict[str, int] = {}
    lowlinks: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    components: list[set[str]] = []

    def connect(node: str) -> None:
        nonlocal index
        indices[node] = index
        lowlinks[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for target in adjacency[node]:
            if target not in indices:
                connect(target)
                lowlinks[node] = min(lowlinks[node], lowlinks[target])
            elif target in on_stack:
                lowlinks[node] = min(lowlinks[node], indices[target])
        if lowlinks[node] != indices[node]:
            return
        component: set[str] = set()
        while stack:
            member = stack.pop()
            on_stack.remove(member)
            component.add(member)
            if member == node:
                break
        self_loop = len(component) == 1 and node in adjacency[node]
        if len(component) > 1 or self_loop:
            components.append(component)

    for node in nodes:
        if node not in indices:
            connect(node)
    return components


def _cycle_has_controlled_exit(
    cycle: set[str], edges: Sequence[PipelineEdge], routers: set[str]
) -> bool:
    """A cycle needs a branch that can leave its SCC or terminate at END."""

    by_source: dict[str, list[PipelineEdge]] = defaultdict(list)
    for edge in edges:
        if edge.source in cycle:
            by_source[edge.source].append(edge)
    for source, source_edges in by_source.items():
        # A custom router has an explicit ``__end__`` route in the compiled graph.
        if source in routers:
            return True
        conditional = [edge for edge in source_edges if edge.condition is not None]
        if not conditional:
            continue
        if any(edge.target not in cycle for edge in conditional):
            return True
        fallbacks = [edge for edge in source_edges if edge.condition is None]
        # With no fallback, a false condition is a declared transition to END.
        if not fallbacks or any(edge.target not in cycle for edge in fallbacks):
            return True
    return False
