import type { NodeAttempt, PipelineEdge, PipelineNode } from "../types";
import { StatusBadge } from "./Common";

interface Props {
  nodes: PipelineNode[];
  edges: PipelineEdge[];
  attempts?: NodeAttempt[];
  currentNodes?: string[];
}

export function PipelineGraph({ nodes, edges, attempts = [], currentNodes = [] }: Props) {
  const statusByNode = new Map<string, string>();
  for (const attempt of attempts) {
    statusByNode.set(attempt.node, attempt.status);
    if (attempt.node_id) statusByNode.set(attempt.node_id, attempt.status);
  }

  if (!nodes.length) {
    return <div className="empty">O snapshot desta execução não contém nodes para desenhar.</div>;
  }

  return (
    <div className="graph" aria-label="Grafo da pipeline">
      <div className="graph__nodes">
        {nodes.map((node, index) => {
          const status =
            (currentNodes.some((current) => current === node.id || current === node.name)
              ? "running"
              : undefined) ||
            statusByNode.get(node.id) ||
            (node.name ? statusByNode.get(node.name) : undefined) ||
            node.status ||
            "pending";
          return (
            <div className="graph__step" key={node.id}>
              <article className={`graph-node ${status === "running" ? "graph-node--current" : ""}`}>
                <div className="eyebrow">NODE {index + 1}</div>
                <h3>{node.name || node.id}</h3>
                <StatusBadge status={status} />
                <dl>
                  <div><dt>Agente</dt><dd>{node.agent || node.agent_id || "—"}</dd></div>
                  <div><dt>Modelo</dt><dd>{node.model || node.llm_config_id || "—"}</dd></div>
                </dl>
              </article>
            </div>
          );
        })}
      </div>
      {edges.length > 0 && (
        <div className="edge-list" aria-label="Conexões">
          <strong>Conexões</strong>
          {edges.map((edge, index) => (
            <span key={`${edge.source}-${edge.target}-${index}`}>
              {edge.source} <b>→</b> {edge.target}
              {edge.condition ? ` (${formatCondition(edge.condition)})` : ""}
            </span>
          ))}
        </div>
      )}
    </div>
  );
}

function formatCondition(condition: NonNullable<PipelineEdge["condition"]>): string {
  if (typeof condition === "string") return condition;
  return `${condition.field} = ${JSON.stringify(condition.equals)}`;
}
