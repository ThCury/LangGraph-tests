import { useMemo, useState } from "react";

import { fluxoDe, trilhaDe } from "../domain/flow";
import { apresentarEvento } from "../events/eventCatalog";
import type { Enlace } from "../events/runEvents";
import type { FaseEnvelope } from "../state/runPhase";
import type { NodeAttempt, PipelineRun, RunEvent, SystemStatus } from "../types";
import {
  esperaNaFila,
  formatDate,
  formatDuration,
  formatJson,
  formatarHora,
  intervalo,
  rotularStatus,
  tokenCount,
} from "../utils/format";
import { StatusBadge } from "./Common";
import { FlowGraph } from "./graph/FlowGraph";
import { PhaseCard } from "./run/PhaseCard";

interface Props {
  run: PipelineRun;
  attempts: NodeAttempt[];
  events: RunEvent[];
  envelope: FaseEnvelope;
  enlace: Enlace;
  sistema: SystemStatus | null;
  agora: number;
  cancelling: boolean;
  onCancel: () => void;
  onRepublicar?: () => void;
}

type Aba = "fluxo" | "tentativas" | "eventos" | "entrada";

function temValor(value: unknown): boolean {
  return value !== undefined && value !== null;
}

function rotuloDoEnlace(enlace: Enlace): { texto: string; classe: string } {
  switch (enlace.estado) {
    case "conectando":
      return { texto: "conectando", classe: "" };
    case "ativo":
      return { texto: "tempo real", classe: "conexao--ativo" };
    case "silencioso":
      return { texto: "sem novidade", classe: "conexao--silencioso" };
    case "sem-sinal":
      return { texto: "sem sinal", classe: "conexao--sem-sinal" };
    case "reconectando":
      return { texto: `reconectando (${enlace.tentativa})`, classe: "conexao--reconectando" };
    case "encerrado":
      return { texto: "encerrado", classe: "" };
  }
}

/** Micro linha do tempo de uma tentativa.
 *
 * `first_token_at` já vinha da API e era descartado pela interface — é o dado que
 * distingue "o modelo está pensando" de "a chamada nem saiu".
 */
function FasesDaTentativa({ attempt }: { attempt: NodeAttempt }) {
  const naFila = intervalo(attempt.queued_at, attempt.started_at);
  const atePrimeiroToken = intervalo(attempt.started_at, attempt.first_token_at);
  const geracao = intervalo(attempt.first_token_at ?? attempt.started_at, attempt.finished_at);
  if (naFila === null && atePrimeiroToken === null && geracao === null) return null;
  return (
    <div className="attempt__fases">
      {naFila !== null ? <div>fila {formatDuration(naFila)}</div> : null}
      {atePrimeiroToken !== null ? (
        <div>1º token {formatDuration(atePrimeiroToken)}</div>
      ) : null}
      {geracao !== null ? <div>geração {formatDuration(geracao)}</div> : null}
    </div>
  );
}

function AttemptCard({
  attempt,
  aberta = false,
}: {
  attempt: NodeAttempt;
  aberta?: boolean;
}) {
  const erros = attempt.validation_error ? attempt.validation_error.split("; ") : [];
  return (
    <details className="attempt" open={aberta || attempt.status !== "completed"}>
      <summary>
        <span>
          <strong>{attempt.node}</strong>
          <small>
            execução {attempt.execution_seq ?? "—"} · tentativa {attempt.attempt}
            {attempt.visit && attempt.visit > 1 ? ` · ${attempt.visit}ª volta` : ""} ·{" "}
            {attempt.provider}/{attempt.model}
          </small>
        </span>
        <span className="row">
          {attempt.retry_reason ? (
            <span className={`chip ${attempt.retryable ? "chip--aviso" : "chip--erro"}`}>
              {attempt.retryable ? "vai tentar de novo" : "não recuperável"}
            </span>
          ) : null}
          <span className="muted">{formatDuration(attempt.duration_ms ?? undefined)}</span>
          <StatusBadge status={attempt.status} />
        </span>
      </summary>
      <div className="attempt__body">
        <FasesDaTentativa attempt={attempt} />
        <div className="audit-facts">
          <span>
            <small>Execução do node</small>
            <b>{attempt.node_execution_id}</b>
          </span>
          <span>
            <small>Agente</small>
            <b>{attempt.agent || attempt.agent_id || "—"}</b>
          </span>
          <span>
            <small>Provider / modelo</small>
            <b>{attempt.provider || "—"} / {attempt.model || "—"}</b>
          </span>
          <span>
            <small>Fila</small>
            <b>{formatDate(attempt.queued_at)}</b>
          </span>
          <span>
            <small>Início</small>
            <b>{formatDate(attempt.started_at)}</b>
          </span>
          <span>
            <small>Primeiro token</small>
            <b>{formatDate(attempt.first_token_at)}</b>
          </span>
          <span>
            <small>Fim</small>
            <b>{formatDate(attempt.finished_at)}</b>
          </span>
          <span>
            <small>Uso</small>
            <b>
              {tokenCount(attempt.usage?.total_tokens)} tokens
              {attempt.usage?.source ? ` · ${attempt.usage.source}` : ""}
            </b>
          </span>
        </div>
        <div className="facts">
          <span>
            duração <b>{formatDuration(attempt.duration_ms ?? undefined)}</b>
          </span>
          <span>
            entrada <b>{tokenCount(attempt.usage?.input_tokens)}</b>
          </span>
          <span>
            saída <b>{tokenCount(attempt.usage?.output_tokens)}</b>
          </span>
          {attempt.retry_reason ? (
            <span>
              motivo <b>{attempt.retry_reason}</b>
            </span>
          ) : null}
        </div>
        {erros.length ? (
          <section>
            <h4>Erros de schema</h4>
            <ul className="muted">
              {erros.map((erro, i) => (
                <li key={i}>{erro}</li>
              ))}
            </ul>
          </section>
        ) : null}
        {attempt.error ? (
          <section>
            <h4>Erro</h4>
            <pre className="audit-content">{formatJson(attempt.error)}</pre>
          </section>
        ) : null}
        {temValor(attempt.answer) ? (
          <section>
            <h4>Resposta completa do node</h4>
            <pre className="audit-content">{formatJson(attempt.answer)}</pre>
          </section>
        ) : (
          <section>
            <h4>Resposta completa do node</h4>
            <p className="muted">O node não produziu uma resposta validada.</p>
          </section>
        )}
        {temValor(attempt.effective_prompt ?? attempt.prompt) ? (
          <section>
            <h4>Prompt efetivo</h4>
            <pre className="audit-content">
              {formatJson(attempt.effective_prompt ?? attempt.prompt)}
            </pre>
          </section>
        ) : null}
        {temValor(attempt.raw_response) ? (
          <section>
            <h4>Resposta original do provider</h4>
            <pre className="audit-content">{attempt.raw_response}</pre>
          </section>
        ) : null}
      </div>
    </details>
  );
}

function AttemptsAudit({
  attempts,
  abertas = false,
}: {
  attempts: NodeAttempt[];
  abertas?: boolean;
}) {
  if (!attempts.length) {
    return <p className="empty">Nenhuma execução de node registrada ainda.</p>;
  }

  return (
    <div className="attempts">
      {[...attempts]
        .sort((a, b) => {
          const ta = a.started_at ? Date.parse(a.started_at) : 0;
          const tb = b.started_at ? Date.parse(b.started_at) : 0;
          return ta - tb || (a.execution_seq ?? 0) - (b.execution_seq ?? 0);
        })
        .map((attempt) => (
          <AttemptCard
            key={attempt.node_execution_id}
            attempt={attempt}
            aberta={abertas}
          />
        ))}
    </div>
  );
}

export function RunInspector({
  run,
  attempts,
  events,
  envelope,
  enlace,
  sistema,
  agora,
  cancelling,
  onCancel,
  onRepublicar,
}: Props) {
  const [aba, setAba] = useState<Aba>("fluxo");
  const [mostrarRuido, setMostrarRuido] = useState(false);

  const fluxo = useMemo(() => fluxoDe(run.nodes, run.edges), [run.edges, run.nodes]);
  const trilha = useMemo(() => trilhaDe(run, attempts), [attempts, run]);
  const enlaceRotulo = rotuloDoEnlace(enlace);
  const podeCancelar = ["queued", "running", "waiting_approval"].includes(run.status);
  const msFila = esperaNaFila(run.created_at, run.started_at, agora);
  const ttfts = attempts
    .map((item) => intervalo(item.started_at, item.first_token_at))
    .filter((valor): valor is number => valor !== null);
  const ttftMedio = ttfts.length
    ? Math.round(ttfts.reduce((soma, valor) => soma + valor, 0) / ttfts.length)
    : null;
  const voltas = Math.max(1, ...attempts.map((item) => item.visit ?? 1));
  const visiveis = mostrarRuido
    ? events
    : events.filter((evento) => !apresentarEvento(evento).ruido);

  return (
    <div className="run-inspector">
      <section className="panel run-hero">
        <div>
          <p className="eyebrow">Execução</p>
          <h2>
            {run.pipeline_name || run.pipeline_id}{" "}
            <small>
              #{run.run_number} · v{run.pipeline_version}
            </small>
          </h2>
          <div className="run-hero__status">
            <StatusBadge status={run.status} />
            <span className={`conexao ${enlaceRotulo.classe}`}>{enlaceRotulo.texto}</span>
            <span className="muted">{run.pipeline_run_id}</span>
          </div>
        </div>
        <div className="run-hero__acoes">
          {podeCancelar ? (
            <button
              className="button button--danger"
              onClick={onCancel}
              disabled={cancelling || run.status === "cancelling"}
            >
              {cancelling ? "Cancelando…" : "Cancelar"}
            </button>
          ) : null}
        </div>
      </section>

      <PhaseCard
        envelope={envelope}
        enlace={enlace}
        sistema={sistema}
        acoes={
          envelope.fase.tipo === "broker-offline" && onRepublicar ? (
            <button className="button" onClick={onRepublicar}>
              Republicar
            </button>
          ) : null
        }
      />

      <section className="panel">
        <div className="usage-grid">
          <div className="metric">
            <span>Espera na fila</span>
            <strong className="small-value">{formatDuration(msFila ?? undefined)}</strong>
          </div>
          <div className="metric metric--accent">
            <span>Duração</span>
            <strong className="small-value">
              {formatDuration(run.duration_ms ?? undefined)}
            </strong>
          </div>
          <div className="metric">
            <span>Tokens</span>
            <strong>{tokenCount(run.usage?.total_tokens)}</strong>
          </div>
          <div className="metric">
            <span>1º token médio</span>
            <strong className="small-value">
              {ttftMedio === null ? "—" : formatDuration(ttftMedio)}
            </strong>
          </div>
          <div className="metric">
            <span>Tentativas / voltas</span>
            <strong className="small-value">
              {attempts.length} / {voltas}
            </strong>
          </div>
        </div>
        <div className="facts">
          <span>
            criada <b>{formatDate(run.created_at)}</b>
          </span>
          <span>
            início <b>{formatDate(run.started_at)}</b>
          </span>
          <span>
            fim <b>{formatDate(run.finished_at)}</b>
          </span>
          <span>
            entrada/saída{" "}
            <b>
              {tokenCount(run.usage?.input_tokens)} / {tokenCount(run.usage?.output_tokens)}
            </b>
          </span>
        </div>
      </section>

      <section className="panel">
        <div className="section-title">
          <div className="row">
            {(
              [
                ["fluxo", "Fluxo"],
                ["tentativas", `Tentativas (${attempts.length})`],
                ["eventos", `Eventos (${events.length})`],
                ["entrada", "Entrada"],
              ] as Array<[Aba, string]>
            ).map(([chave, rotulo]) => (
              <button
                key={chave}
                className={aba === chave ? "button button--pequeno" : "button button--ghost button--pequeno"}
                onClick={() => setAba(chave)}
              >
                {rotulo}
              </button>
            ))}
          </div>
        </div>

        {aba === "fluxo" ? <FlowGraph fluxo={fluxo} trilha={trilha} /> : null}

        {aba === "tentativas" ? (
          attempts.length ? (
            <div className="attempts">
              {[...attempts]
                .sort((a, b) => {
                  const ta = a.started_at ? Date.parse(a.started_at) : 0;
                  const tb = b.started_at ? Date.parse(b.started_at) : 0;
                  return ta - tb || (a.execution_seq ?? 0) - (b.execution_seq ?? 0);
                })
                .map((attempt) => (
                  <AttemptCard key={attempt.node_execution_id} attempt={attempt} />
                ))}
            </div>
          ) : (
            <p className="empty">Nenhuma tentativa registrada ainda.</p>
          )
        ) : null}

        {aba === "eventos" ? (
          <>
            <div className="row" style={{ justifyContent: "flex-end", marginBottom: 8 }}>
              <button
                className="button button--ghost button--pequeno"
                onClick={() => setMostrarRuido((valor) => !valor)}
              >
                {mostrarRuido ? "Ocultar consumo" : "Mostrar tudo"}
              </button>
            </div>
            {visiveis.length ? (
              <ol className="timeline">
                {visiveis.map((evento) => {
                  const apresentacao = apresentarEvento(evento);
                  return (
                    <li key={evento.event_id} data-tom={apresentacao.tom}>
                      <time dateTime={evento.occurred_at}>
                        {formatarHora(evento.occurred_at)}
                      </time>
                      <span className="timeline__texto">
                        <span aria-hidden>{apresentacao.icone}</span> {apresentacao.titulo}
                      </span>
                      <span className="timeline__detalhe">{apresentacao.detalhe ?? ""}</span>
                    </li>
                  );
                })}
              </ol>
            ) : (
              <p className="empty">Nenhum evento recebido ainda.</p>
            )}
          </>
        ) : null}

        {aba === "entrada" ? (
          <>
            <h4 className="muted">Entrada da execução</h4>
            <pre>{formatJson(run.input)}</pre>
            {run.error ? (
              <>
                <h4 className="muted">Erro</h4>
                <pre>{formatJson(run.error)}</pre>
              </>
            ) : null}
          </>
        ) : null}
      </section>

      {run.status === "failed" && run.error ? (
        <div className="banner banner--error" role="alert">
          {rotularStatus(run.status)}: {run.error.message}
        </div>
      ) : null}
    </div>
  );
}
