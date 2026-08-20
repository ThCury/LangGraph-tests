import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import {
  cancelRun,
  getRun,
  getRunAttempts,
  listPipelines,
  listRunsPage,
  startRun,
} from "./api/client";
import { ErrorBanner, Loading, StatusBadge } from "./components/Common";
import { PipelineGraph } from "./components/PipelineGraph";
import { RunInspector } from "./components/RunInspector";
import { getCachedRunEvents, streamRunEvents } from "./events/runEvents";
import type { NodeAttempt, Pipeline, PipelineRun, RunEvent, RunFilters } from "./types";
import { formatDate, formatDuration, tokenCount } from "./utils/format";

type Page = "pipelines" | "history" | "run";

function readRoute(): { page: Page; runId: string } {
  const params = new URLSearchParams(window.location.search);
  const runId = params.get("run_id") || "";
  if (runId) return { page: "run", runId };
  return {
    page: params.get("page") === "history" ? "history" : "pipelines",
    runId: "",
  };
}

function writeRoute(page: Page, runId = ""): void {
  const url = new URL(window.location.href);
  if (page === "pipelines") url.searchParams.delete("page");
  else url.searchParams.set("page", page);
  if (page === "run" && runId) url.searchParams.set("run_id", runId);
  else url.searchParams.delete("run_id");
  window.history.pushState({}, "", url);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : "Ocorreu um erro inesperado.";
}

function RunMonitor({ partitionId, runId, onBack }: { partitionId: string; runId: string; onBack: () => void }) {
  const [run, setRun] = useState<PipelineRun>();
  const [attempts, setAttempts] = useState<NodeAttempt[]>([]);
  const [events, setEvents] = useState<RunEvent[]>(() => getCachedRunEvents(runId));
  const [connected, setConnected] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [error, setError] = useState("");
  const refreshTimer = useRef<number | undefined>(undefined);

  const refresh = useCallback(async () => {
    try {
      const nextRun = await getRun(partitionId, runId);
      let nextAttempts = nextRun.attempts || nextRun.responses || [];
      try {
        nextAttempts = await getRunAttempts(partitionId, runId);
      } catch {
        // O resumo pode trazer as tentativas embutidas durante a projeção inicial.
      }
      setRun(nextRun);
      setAttempts(nextAttempts);
      setError("");
    } catch (loadError) {
      setError(errorMessage(loadError));
    }
  }, [partitionId, runId]);

  useEffect(() => { void refresh(); }, [refresh]);

  useEffect(() => {
    const controller = new AbortController();
    void streamRunEvents({
      partitionId,
      runId,
      signal: controller.signal,
      onConnection: setConnected,
      onError: (streamError) => setError(streamError.message),
      onEvent: (event) => {
        setEvents((current) => current.some((item) => item.event_id === event.event_id) ? current : [...current, event]);
        window.clearTimeout(refreshTimer.current);
        refreshTimer.current = window.setTimeout(() => void refresh(), 120);
      },
    });
    return () => {
      controller.abort();
      window.clearTimeout(refreshTimer.current);
    };
  }, [partitionId, refresh, runId]);

  async function handleCancel() {
    if (!window.confirm("Deseja solicitar o cancelamento desta execução? A chamada atual pode terminar antes da interrupção.")) return;
    setCancelling(true);
    try {
      const updated = await cancelRun(partitionId, runId);
      setRun(updated);
      setError("");
    } catch (cancelError) {
      setError(errorMessage(cancelError));
    } finally {
      setCancelling(false);
    }
  }

  return (
    <>
      <button className="back" onClick={onBack}>← Voltar</button>
      <ErrorBanner message={error} />
      {!run ? <Loading label="Carregando execução…" /> : (
        <RunInspector run={run} attempts={attempts} events={events} streamConnected={connected} cancelling={cancelling} onCancel={() => void handleCancel()} />
      )}
    </>
  );
}

function PipelinesPage({
  partitionId,
  onOpenRun,
}: {
  partitionId: string;
  onOpenRun: (runId: string) => void;
}) {
  const [pipelines, setPipelines] = useState<Pipeline[]>([]);
  const [selectedKey, setSelectedKey] = useState("");
  const [prompt, setPrompt] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const pendingRequest = useRef<{ fingerprint: string; key: string } | undefined>(undefined);

  useEffect(() => {
    setLoading(true);
    listPipelines(partitionId)
      .then((items) => {
        setPipelines(items);
        setSelectedKey((current) =>
          current && items.some((item) => `${item.pipeline_id}@${item.version}` === current)
            ? current
            : items[0]
              ? `${items[0].pipeline_id}@${items[0].version}`
              : "",
        );
        setError("");
      })
      .catch((loadError) => setError(errorMessage(loadError)))
      .finally(() => setLoading(false));
  }, [partitionId]);

  const selected = pipelines.find(
    (pipeline) => `${pipeline.pipeline_id}@${pipeline.version}` === selectedKey,
  );

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (!selected || !prompt.trim()) return;
    setSubmitting(true);
    try {
      const input = { prompt: prompt.trim() };
      const fingerprint = JSON.stringify([
        partitionId,
        selected.pipeline_id,
        selected.version,
        input,
      ]);
      if (pendingRequest.current?.fingerprint !== fingerprint) {
        pendingRequest.current = { fingerprint, key: crypto.randomUUID() };
      }
      const run = await startRun(
        partitionId,
        selected.pipeline_id,
        selected.version,
        input,
        pendingRequest.current.key,
      );
      pendingRequest.current = undefined;
      onOpenRun(run.pipeline_run_id);
    } catch (startError) {
      setError(errorMessage(startError));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="page-grid">
      <section className="panel pipeline-list">
        <div className="section-title"><div><div className="eyebrow">PUBLICADAS</div><h2>Pipelines</h2></div><span>{pipelines.length}</span></div>
        <ErrorBanner message={error} />
        {loading ? <Loading /> : pipelines.length === 0 ? <div className="empty">Nenhuma pipeline publicada nesta partição.</div> : (
          <div className="pipeline-buttons">
            {pipelines.map((pipeline) => (
              <button
                className={`${pipeline.pipeline_id}@${pipeline.version}` === selectedKey ? "pipeline-button pipeline-button--active" : "pipeline-button"}
                key={`${pipeline.pipeline_id}@${pipeline.version}`}
                onClick={() => setSelectedKey(`${pipeline.pipeline_id}@${pipeline.version}`)}
              >
                <span><strong>{pipeline.name}</strong><small>{pipeline.description || pipeline.pipeline_id}</small></span>
                <span className="version">v{pipeline.version}</span>
              </button>
            ))}
          </div>
        )}
      </section>

      <div className="pipeline-main">
        {selected ? (
          <>
            <section className="panel">
              <div className="section-title"><div><div className="eyebrow">{selected.kind || "PIPELINE"} · VERSÃO {selected.version}</div><h1>{selected.name}</h1></div></div>
              <p className="muted">{selected.description || "Sem descrição."}</p>
              <PipelineGraph nodes={selected.nodes || []} edges={selected.edges || []} />
            </section>
            <section className="panel run-form">
              <div className="eyebrow">NOVA EXECUÇÃO</div>
              <h2>Enviar entrada</h2>
              <form onSubmit={(event) => void submit(event)}>
                <label htmlFor="prompt">Prompt</label>
                <textarea id="prompt" value={prompt} onChange={(event) => setPrompt(event.target.value)} placeholder="Digite a entrada da pipeline…" rows={6} required />
                <div className="form-footer">
                  <small>Uma chave de idempotência única será enviada com a solicitação.</small>
                  <button className="button" disabled={submitting || !prompt.trim()}>{submitting ? "Iniciando…" : "Executar pipeline"}</button>
                </div>
              </form>
            </section>
          </>
        ) : !loading && <section className="panel empty">Selecione uma pipeline.</section>}
      </div>
    </div>
  );
}

function HistoryPage({ partitionId, onOpenRun }: { partitionId: string; onOpenRun: (runId: string) => void }) {
  const [filters, setFilters] = useState<RunFilters>({});
  const [draft, setDraft] = useState<RunFilters>({});
  const [runs, setRuns] = useState<PipelineRun[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [nextCursor, setNextCursor] = useState<string | null>(null);

  useEffect(() => {
    setLoading(true);
    listRunsPage(partitionId, filters)
      .then((page) => {
        setRuns(page.items);
        setNextCursor(page.next_cursor ?? null);
        setError("");
      })
      .catch((loadError) => setError(errorMessage(loadError)))
      .finally(() => setLoading(false));
  }, [filters, partitionId]);

  function apply(event: FormEvent) {
    event.preventDefault();
    setFilters({
      ...draft,
      started_from: localDateTimeToUtc(draft.started_from),
      started_to: localDateTimeToUtc(draft.started_to),
    });
  }

  async function loadMore() {
    if (!nextCursor) return;
    setLoading(true);
    try {
      const page = await listRunsPage(partitionId, filters, nextCursor);
      setRuns((current) => [
        ...current,
        ...page.items.filter(
          (item) => !current.some((existing) => existing.pipeline_run_id === item.pipeline_run_id),
        ),
      ]);
      setNextCursor(page.next_cursor ?? null);
    } catch (loadError) {
      setError(errorMessage(loadError));
    } finally {
      setLoading(false);
    }
  }

  return (
    <div>
      <section className="panel">
        <div className="section-title"><div><div className="eyebrow">AUDITORIA</div><h1>Histórico de execuções</h1></div></div>
        <form className="filters" onSubmit={apply}>
          <label>Pipeline<input value={draft.pipeline_id || ""} onChange={(e) => setDraft({ ...draft, pipeline_id: e.target.value })} placeholder="caveman_pipeline" /></label>
          <label>Status<select value={draft.status || ""} onChange={(e) => setDraft({ ...draft, status: e.target.value })}><option value="">Todos</option>{["queued", "running", "completed", "failed", "cancelling", "cancelled"].map((value) => <option key={value}>{value}</option>)}</select></label>
          <label>De<input type="datetime-local" value={draft.started_from || ""} onChange={(e) => setDraft({ ...draft, started_from: e.target.value })} /></label>
          <label>Até<input type="datetime-local" value={draft.started_to || ""} onChange={(e) => setDraft({ ...draft, started_to: e.target.value })} /></label>
          <label>Modelo<input value={draft.model || ""} onChange={(e) => setDraft({ ...draft, model: e.target.value })} placeholder="qwen3:8b" /></label>
          <label>Agente<input value={draft.agent || ""} onChange={(e) => setDraft({ ...draft, agent: e.target.value })} placeholder="gruk" /></label>
          <div className="filter-actions"><button className="button">Filtrar</button><button type="button" className="button button--ghost" onClick={() => { setDraft({}); setFilters({}); }}>Limpar</button></div>
        </form>
      </section>
      <ErrorBanner message={error} />
      <section className="panel table-panel">
        {loading ? <Loading /> : runs.length === 0 ? <div className="empty">Nenhuma execução encontrada.</div> : (
          <div className="table-scroll"><table><thead><tr><th>Pipeline</th><th>Execução</th><th>Status</th><th>Início</th><th>Duração</th><th>Tokens</th><th></th></tr></thead><tbody>
            {runs.map((run) => <tr key={run.pipeline_run_id}><td><strong>{run.pipeline_name || run.pipeline_id}</strong><small>v{run.pipeline_version}</small></td><td>#{run.run_number}</td><td><StatusBadge status={run.status} /></td><td>{formatDate(run.started_at || run.created_at)}</td><td>{formatDuration(run.duration_ms)}</td><td>{tokenCount(run.usage?.total_tokens)}</td><td><button className="link-button" onClick={() => onOpenRun(run.pipeline_run_id)}>Abrir →</button></td></tr>)}
          </tbody></table></div>
        )}
      </section>
      {nextCursor && (
        <button className="button button--ghost" disabled={loading} onClick={() => void loadMore()}>
          {loading ? "Carregando…" : "Carregar mais"}
        </button>
      )}
    </div>
  );
}

function localDateTimeToUtc(value?: string): string | undefined {
  if (!value) return undefined;
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? undefined : parsed.toISOString();
}

export default function App() {
  const initialRoute = useMemo(readRoute, []);
  const [page, setPage] = useState<Page>(initialRoute.page);
  const [runId, setRunId] = useState(initialRoute.runId);
  const [partitionId, setPartitionId] = useState(() => localStorage.getItem("pipeline:partition-id") || "default");
  const [partitionDraft, setPartitionDraft] = useState(partitionId);

  useEffect(() => {
    const onPopState = () => {
      const route = readRoute();
      setPage(route.page);
      setRunId(route.runId);
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const title = useMemo(() => page === "history" ? "Histórico" : page === "run" ? "Execução" : "Pipelines", [page]);

  function navigate(next: Page) {
    setPage(next);
    if (next !== "run") setRunId("");
    writeRoute(next, next === "run" ? runId : "");
  }

  function openRun(nextRunId: string) {
    setRunId(nextRunId);
    setPage("run");
    writeRoute("run", nextRunId);
  }

  function savePartition(event: FormEvent) {
    event.preventDefault();
    const next = partitionDraft.trim() || "default";
    localStorage.setItem("pipeline:partition-id", next);
    setPartitionId(next);
    navigate("pipelines");
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand"><span className="brand__mark">⌁</span><span><strong>Agent Flow</strong><small>Pipeline console</small></span></div>
        <nav aria-label="Navegação principal">
          <button className={page === "pipelines" ? "active" : ""} onClick={() => navigate("pipelines")}><span>◫</span>Pipelines</button>
          <button className={page === "history" ? "active" : ""} onClick={() => navigate("history")}><span>◷</span>Histórico</button>
          {page === "run" && <button className="active"><span>●</span>Execução atual</button>}
        </nav>
        <form className="partition" onSubmit={savePartition}>
          <label htmlFor="partition">Partição</label>
          <input id="partition" value={partitionDraft} onChange={(event) => setPartitionDraft(event.target.value)} />
          <button>Aplicar</button>
        </form>
      </aside>
      <main>
        <header className="topbar"><div><span className="eyebrow">CONSOLE</span><h1>{title}</h1></div><div className="topbar__meta"><span>partition_id</span><strong>{partitionId}</strong></div></header>
        <div className="content">
          {page === "pipelines" && <PipelinesPage partitionId={partitionId} onOpenRun={openRun} />}
          {page === "history" && <HistoryPage partitionId={partitionId} onOpenRun={openRun} />}
          {page === "run" && runId && <RunMonitor partitionId={partitionId} runId={runId} onBack={() => navigate("history")} />}
        </div>
      </main>
    </div>
  );
}
