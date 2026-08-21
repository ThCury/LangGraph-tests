"""Regras explícitas para impedir transições de execução inválidas."""

from app.domain.models import NodeStatus, PipelineStatus

PIPELINE_TRANSITIONS: dict[PipelineStatus, frozenset[PipelineStatus]] = {
    PipelineStatus.QUEUED: frozenset(
        {
            PipelineStatus.RUNNING,
            PipelineStatus.CANCELLING,
            PipelineStatus.CANCELLED,
            PipelineStatus.FAILED,
        }
    ),
    PipelineStatus.RUNNING: frozenset(
        {
            PipelineStatus.COMPLETED,
            PipelineStatus.FAILED,
            PipelineStatus.CANCELLING,
        }
    ),
    PipelineStatus.CANCELLING: frozenset({PipelineStatus.CANCELLED, PipelineStatus.FAILED}),
    PipelineStatus.COMPLETED: frozenset(),
    PipelineStatus.FAILED: frozenset(),
    PipelineStatus.CANCELLED: frozenset(),
}

NODE_TRANSITIONS: dict[NodeStatus, frozenset[NodeStatus]] = {
    NodeStatus.PENDING: frozenset({NodeStatus.RUNNING, NodeStatus.CANCELLED, NodeStatus.SKIPPED}),
    NodeStatus.RUNNING: frozenset(
        {
            NodeStatus.COMPLETED,
            NodeStatus.INVALID_RESPONSE,
            NodeStatus.FAILED,
            NodeStatus.CANCELLED,
        }
    ),
    NodeStatus.INVALID_RESPONSE: frozenset({NodeStatus.RUNNING, NodeStatus.FAILED}),
    NodeStatus.COMPLETED: frozenset(),
    NodeStatus.FAILED: frozenset(),
    NodeStatus.CANCELLED: frozenset(),
    NodeStatus.SKIPPED: frozenset(),
}


def validate_pipeline_transition(
    current: PipelineStatus | str, target: PipelineStatus | str
) -> None:
    current = PipelineStatus(current)
    target = PipelineStatus(target)
    if current == target:
        return
    if target not in PIPELINE_TRANSITIONS[current]:
        raise ValueError(f"Transição de pipeline inválida: {current.value} -> {target.value}")


def validate_node_transition(current: NodeStatus | str, target: NodeStatus | str) -> None:
    current = NodeStatus(current)
    target = NodeStatus(target)
    if current == target:
        return
    if target not in NODE_TRANSITIONS[current]:
        raise ValueError(f"Transição de node inválida: {current.value} -> {target.value}")
