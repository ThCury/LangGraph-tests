import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import {
  cancelRun,
  descreverErro,
  listPipelines,
  listRunsPage,
  startRun,
} from "./api/client";
import { ErrorBanner, Loading, StatusBadge } from "./components/Common";
import { FlowGraph } from "./components/graph/FlowGraph";
import { RunInspector } from "./components/RunInspector";
import { fluxoDe } from "./domain/flow";
import { useRunLive } from "./state/useRunLive";
import { useTheme } from "./state/useTheme";
import type { Pipeline, PipelineRun, RunFilters } from "./types";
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

function RunMonitor({
  partitionId,
  runId,
  onBack,
}: {
  partitionId: string;
  runId: string;
  onBack: () => void;
}) {
  const vivo = useRunLive(partitionId, runId);
  const [cancelling, setCancelling] = useState(false);
  const [erroAcao, setErroAcao] = useState("");

  async function handleCancel() {
    if (
      !window.confirm(
        "Solicitar o cancelamento desta execução? A chamada atual pode terminar antes da interrupção.",
      )
    ) {
      return;
    }
    setCancelling(true);
    try {
      await cancelRun(partitionId, runId);
      vivo.recarregar();
      setErroAcao("");
    } catch (falha) {
      setErroAcao(errorMessage(falha));
    } finally {
      setCancelling(false);
    }
  }

  const descrito = vivo.erro ? descreverErro(vivo.erro) : null;

  return (
    <>
      <button className="back" onClick={onBack}>
        ← Voltar
      </button>
      {erroAcao ? <ErrorBanner message={erroAcao} /> : null}
      {descrito && !vivo.run ? (
        <div className="banner banner--error" role="alert">
          <strong>{descrito.titulo}</strong>
          {descrito.detalhe ? <> — {descrito.detalhe}</> : null}{" "}
          <button className="link-button" onClick={vivo.recarregar}>
            Tentar novamente
          </button>
        </div>
      ) : null}
      {!vivo.run ? (
        <Loading label="Carregando execução…" />
      ) : (
        <RunInspector
          run={vivo.run}
          attempts={vivo.attempts}
          events={vivo.events}
          envelope={vivo.envelope}
          enlace={vivo.enlace}
          sistema={vivo.sistema}
          agora={vivo.agora}
          cancelling={cancelling}
          onCancel={() => void handleCancel()}
          onRepublicar={vivo.recarregar}
        />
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
  // A chave vive em sessionStorage, não num ref: um reload depois de um POST que falhou
  // geraria chave nova e criaria uma segunda execução para a mesma intenção.
  const chaveDeIdempotencia = (fingerprint: string): string => {
    const slot = `run:idem:${fingerprint}`;
    try {
      const salva = sessionStorage.getItem(slot);
      if (salva) return salva;
      const nova = crypto.randomUUID();
      sessionStorage.setItem(slot, nova);
      return nova;
    } catch {
      return crypto.randomUUID();
    }
  };
  const limparChave = (fingerprint: string): void => {
    try {
      sessionStorage.removeItem(`run:idem:${fingerprint}`);
    } catch {
      /* sem storage: nada a limpar */
    }
  };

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
      const run = await startRun(
        partitionId,
        selected.pipeline_id,
        selected.version,
        input,
        chaveDeIdempotencia(fingerprint),
      );
      limparChave(fingerprint);
      onOpenRun(run.pipeline_run_id);
    } catch (startError) {
      const descrito = descreverErro(startError);
      // 503 com a execução já criada: a run existe e é retomável, então abrir a tela dela
      // é melhor que mostrar um erro e perder o rastro.
      const runOrfa =
        startError && typeof startError === "object" && "runId" in startError
          ? (startError as { runId?: string | null }).runId
          : null;
      if (runOrfa) {
        onOpenRun(runOrfa);
        return;
      }
      setError(descrito.detalhe ? `${descrito.titulo}: ${descrito.detalhe}` : descrito.titulo);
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
              <FlowGraph fluxo={fluxoDe(selected.nodes, selected.edges)} />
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
  const { tema, alternar } = useTheme();
  const [page, setPage] = useState<Page>(initialRoute.page);
  const [runId, setRunId] = useState(initialRoute.runId);
  // A partição continua fazendo parte do contrato da API, mas não é uma configuração
  // operacional da console. Mantemos o valor já salvo para não trocar silenciosamente
  // o tenant de quem usava a versão anterior da interface.
  const partitionId = useMemo(
    () => localStorage.getItem("pipeline:partition-id") || "default",
    [],
  );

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

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand"><span className="brand__mark">⌁</span><span><strong>Agent Flow</strong><small>Pipeline console</small></span></div>
        <nav aria-label="Navegação principal">
          <button className={page === "pipelines" ? "active" : ""} onClick={() => navigate("pipelines")}><span>◫</span>Pipelines</button>
          <button className={page === "history" ? "active" : ""} onClick={() => navigate("history")}><span>◷</span>Histórico</button>
          {page === "run" && <button className="active"><span>●</span>Execução atual</button>}
        </nav>
      </aside>
      <main>
        <header className="topbar"><div><span className="eyebrow">CONSOLE</span><h1>{title}</h1></div><div className="topbar__meta"><span>partition_id</span><strong>{partitionId}</strong><button className="tema-toggle" onClick={alternar} title="Alternar tema">{tema === "claro" ? "☀ claro" : tema === "escuro" ? "☾ escuro" : "◐ sistema"}</button></div></header>
        <div className="content">
          {page === "pipelines" && <PipelinesPage partitionId={partitionId} onOpenRun={openRun} />}
          {page === "history" && <HistoryPage partitionId={partitionId} onOpenRun={openRun} />}
          {page === "run" && runId && <RunMonitor partitionId={partitionId} runId={runId} onBack={() => navigate("history")} />}
        </div>
      </main>
    </div>
  );
}
