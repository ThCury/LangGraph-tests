import type { ApiError, NodeAttempt, PipelineRun, RunEvent } from "../types";
import { formatDate, formatDuration, formatJson } from "../utils/format";
import { StatusBadge, UsageCards } from "./Common";
import { PipelineGraph } from "./PipelineGraph";

interface Props {
  run: PipelineRun;
  attempts: NodeAttempt[];
  events: RunEvent[];
  streamConnected: boolean;
  cancelling: boolean;
  onCancel: () => void;
}

function formatApiError(error?: ApiError | null): string {
  if (!error) return "";
  return error.message || error.type;
}

function AttemptCard({ attempt }: { attempt: NodeAttempt }) {
  return (
    <details className="attempt" open={attempt.status !== "completed"}>
      <summary>
        <span>
          <strong>{attempt.node}</strong>
          <small>{attempt.agent} · {attempt.provider}/{attempt.model} · tentativa {attempt.attempt}</small>
        </span>
        <StatusBadge status={attempt.status} />
      </summary>
      <div className="attempt__body">
        <UsageCards usage={attempt.usage} />
        <div className="facts">
          <span><b>Início:</b> {formatDate(attempt.started_at)}</span>
          <span><b>Fim:</b> {formatDate(attempt.finished_at)}</span>
          <span><b>Duração:</b> {formatDuration(attempt.duration_ms)}</span>
          {attempt.visit !== undefined && <span><b>Visita:</b> {attempt.visit}</span>}
        </div>
        {(attempt.effective_prompt || attempt.prompt) && (
          <section><h4>Prompt efetivo</h4><pre>{attempt.effective_prompt || attempt.prompt}</pre></section>
        )}
        {attempt.answer !== undefined && (
          <section><h4>Resposta validada</h4><pre>{formatJson(attempt.answer)}</pre></section>
        )}
        {attempt.raw_response && (
          <section><h4>Resposta original</h4><pre>{attempt.raw_response}</pre></section>
        )}
        {(attempt.validation_error || attempt.error) && (
          <div className="banner banner--error">
            {attempt.validation_error || formatApiError(attempt.error)}
          </div>
        )}
      </div>
    </details>
  );
}

export function RunInspector({ run, attempts, events, streamConnected, cancelling, onCancel }: Props) {
  const isActive = ["queued", "running", "cancelling"].includes(run.status);
  const nodes = run.nodes || Array.from(new Set(attempts.map((item) => item.node))).map((id) => ({ id }));

  return (
    <div className="run-inspector">
      <section className="panel run-hero">
        <div>
          <div className="eyebrow">EXECUÇÃO #{run.run_number}</div>
          <h2>{run.pipeline_name || run.pipeline_id} <small>v{run.pipeline_version}</small></h2>
          <div className="run-hero__status">
            <StatusBadge status={run.status} />
            {isActive && <span className={`connection ${streamConnected ? "connection--on" : ""}`}>{streamConnected ? "tempo real conectado" : "reconectando stream"}</span>}
          </div>
        </div>
        {isActive && run.status !== "cancelling" && (
          <button className="button button--danger" disabled={cancelling} onClick={onCancel}>
            {cancelling ? "Cancelando…" : "Cancelar execução"}
          </button>
        )}
      </section>

      {run.error && <div className="banner banner--error">{formatApiError(run.error)}</div>}

      <section className="panel">
        <div className="section-title"><div><div className="eyebrow">CONSUMO</div><h2>Tokens acumulados</h2></div></div>
        <UsageCards usage={run.usage} />
        <div className="facts">
          <span><b>Criada:</b> {formatDate(run.created_at)}</span>
          <span><b>Início:</b> {formatDate(run.started_at)}</span>
          <span><b>Fim:</b> {formatDate(run.finished_at)}</span>
          <span><b>Duração:</b> {formatDuration(run.duration_ms)}</span>
        </div>
      </section>

      <section className="panel">
        <div className="section-title"><div><div className="eyebrow">FLUXO</div><h2>Estado dos nodes</h2></div></div>
        <PipelineGraph nodes={nodes} edges={run.edges || []} attempts={attempts} currentNodes={run.current_nodes} />
      </section>

      <section className="panel">
        <div className="section-title"><div><div className="eyebrow">RESULTADOS</div><h2>Respostas e tentativas</h2></div><span>{attempts.length}</span></div>
        <div className="attempts">
          {attempts.length ? attempts.map((attempt) => <AttemptCard attempt={attempt} key={`${attempt.node_execution_id}-${attempt.attempt}`} />) : <div className="empty">Nenhuma tentativa registrada ainda.</div>}
        </div>
      </section>

      <section className="panel">
        <div className="section-title"><div><div className="eyebrow">AUDITORIA</div><h2>Linha do tempo</h2></div><span>{events.length}</span></div>
        <ol className="timeline">
          {events.length ? events.map((event) => (
            <li key={event.event_id}>
              <time>{formatDate(event.occurred_at)}</time>
              <strong>{event.type.replaceAll("_", " ")}</strong>
              {event.node_id && <span>{event.node_id}</span>}
            </li>
          )) : <li className="empty">Os eventos aparecerão aqui.</li>}
        </ol>
      </section>
    </div>
  );
}
