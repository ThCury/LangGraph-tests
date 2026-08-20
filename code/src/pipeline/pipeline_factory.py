from collections.abc import Sequence

from langgraph.graph import END, START, StateGraph

from src.node import Node, NodeState


class PipelineFactory:
    """Cria pipelines de node único, chain ou grafo."""

    @classmethod
    def create_node(cls, node: Node):
        return cls.create_graph(
            nodes=[node],
            edges=[],
            entry_nodes=[node.name],
            finish_nodes=[node.name],
        )

    @classmethod
    def create_chain(cls, nodes: Sequence[Node]):
        cls._validate_nodes(nodes)
        edges = [
            (nodes[index].name, nodes[index + 1].name)
            for index in range(len(nodes) - 1)
        ]
        return cls.create_graph(
            nodes=nodes,
            edges=edges,
            entry_nodes=[nodes[0].name],
            finish_nodes=[nodes[-1].name],
        )

    @classmethod
    def create_graph(
        cls,
        nodes: Sequence[Node],
        edges: Sequence[tuple[str, str]],
        entry_nodes: Sequence[str],
        finish_nodes: Sequence[str],
    ):
        cls._validate_nodes(nodes)
        node_names = {node.name for node in nodes}

        referenced_nodes = {
            name
            for edge in edges
            for name in edge
        } | set(entry_nodes) | set(finish_nodes)
        unknown_nodes = referenced_nodes - node_names
        if unknown_nodes:
            names = ", ".join(sorted(unknown_nodes))
            raise ValueError(f"Nodes não registrados na pipeline: {names}")

        graph = StateGraph(NodeState)
        for node in nodes:
            graph.add_node(node.name, node.action)
        for source, target in edges:
            graph.add_edge(source, target)
        for node_name in entry_nodes:
            graph.add_edge(START, node_name)
        for node_name in finish_nodes:
            graph.add_edge(node_name, END)

        return graph.compile()

    @staticmethod
    def _validate_nodes(nodes: Sequence[Node]) -> None:
        if not nodes:
            raise ValueError("A pipeline precisa de pelo menos um node")

        names = [node.name for node in nodes]
        if len(names) != len(set(names)):
            raise ValueError("Cada node da pipeline precisa ter um nome único")
