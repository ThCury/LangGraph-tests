import { API_BASE } from "../api/client";
import type { RunEvent } from "../types";

/** Estado do canal de tempo real, como a interface precisa contar a verdade.
 *
 * Antes isto era um booleano `connected`, e o resultado era a tela mais enganosa
 * possível: com o worker desligado o stream fica perfeitamente saudável (o servidor
 * manda heartbeat a cada 15 s), então o rótulo dizia "tempo real conectado" em verde
 * sobre uma tela que não se movia. Conexão viva e execução progredindo são duas coisas
 * diferentes, e a interface tem de saber distinguir.
 */
export type Enlace =
  | { estado: "conectando" }
  | { estado: "ativo"; silencioMs: number }
  | { estado: "silencioso"; silencioMs: number }
  | { estado: "sem-sinal"; silencioMs: number }
  | { estado: "reconectando"; tentativa: number; proximaEmMs: number }
  | { estado: "encerrado"; motivo: "terminal" | "abortado" };

interface StreamOptions {
  partitionId: string;
  runId: string;
  signal: AbortSignal;
  onEvent: (event: RunEvent) => void;
  onEnlace: (enlace: Enlace) => void;
  /** Qualquer byte recebido, inclusive heartbeat: prova de que o canal está vivo. */
  onSinal: (ts: number) => void;
  onError: (error: Error) => void;
}

const LIMITE_CACHE_RUNS = 40;
const cursors = new Map<string, string>();
const eventCache = new Map<string, RunEvent[]>();

export function getCachedRunEvents(runId: string): RunEvent[] {
  return [...(eventCache.get(runId) || [])];
}

function cacheEvent(runId: string, event: RunEvent): void {
  const events = getCachedRunEvents(runId);
  if (!events.some((item) => item.event_id === event.event_id)) events.push(event);
  eventCache.set(runId, events.slice(-500));
  // Os mapas são globais e o usuário navega entre execuções; sem teto, uma sessão longa
  // acumula o histórico de toda execução que ele abriu.
  if (eventCache.size > LIMITE_CACHE_RUNS) {
    const maisAntigo = eventCache.keys().next().value;
    if (maisAntigo !== undefined && maisAntigo !== runId) {
      eventCache.delete(maisAntigo);
      cursors.delete(maisAntigo);
    }
  }
}

interface BlocoSse {
  id?: string;
  event?: string;
  data?: string;
  comentario?: string;
}

function parseBlock(block: string): BlocoSse {
  const result: BlocoSse = {};
  const data: string[] = [];
  for (const line of block.split(/\r?\n/)) {
    if (!line) continue;
    if (line.startsWith(":")) {
      // Heartbeat do servidor. Antes era descartado aqui, e com isso a interface não
      // tinha como saber "o canal está vivo, mas nada aconteceu" — que é exatamente o
      // estado de uma execução parada na fila.
      result.comentario = line.slice(1).trim();
      continue;
    }
    const separator = line.indexOf(":");
    const field = separator < 0 ? line : line.slice(0, separator);
    const value = separator < 0 ? "" : line.slice(separator + 1).replace(/^ /, "");
    if (field === "data") data.push(value);
    else if (field === "id") result.id = value;
    else if (field === "event") result.event = value;
  }
  if (data.length) result.data = data.join("\n");
  return result;
}

const TERMINAL_EVENTS = new Set([
  "pipeline_completed",
  "pipeline_failed",
  "pipeline_cancelled",
]);

export function ehEventoTerminal(tipo: string): boolean {
  return TERMINAL_EVENTS.has(tipo);
}

async function consume(response: Response, options: StreamOptions): Promise<boolean> {
  if (!response.body) throw new Error("O navegador não disponibilizou o stream SSE.");
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";

  while (!options.signal.aborted) {
    const { value, done } = await reader.read();
    if (done) break;
    buffer += value;
    const blocks = buffer.split(/\r?\n\r?\n/);
    buffer = blocks.pop() ?? "";
    for (const block of blocks) {
      const message = parseBlock(block);
      options.onSinal(Date.now());
      if (!message.data) continue;
      try {
        const parsed = JSON.parse(message.data) as Partial<RunEvent>;
        const event: RunEvent = {
          event_id: parsed.event_id || crypto.randomUUID(),
          type: message.event || parsed.type || "message",
          occurred_at: parsed.occurred_at || new Date().toISOString(),
          pipeline_run_id: parsed.pipeline_run_id || options.runId,
          node_id: parsed.node_id,
          event_seq: parsed.event_seq,
          data: parsed.data || {},
        };
        if (message.id) cursors.set(options.runId, message.id);
        cacheEvent(options.runId, event);
        options.onEvent(event);
        if (TERMINAL_EVENTS.has(event.type)) return true;
      } catch {
        options.onError(new Error("Foi recebido um evento SSE com JSON inválido."));
      }
    }
  }
  return false;
}

export async function streamRunEvents(options: StreamOptions): Promise<void> {
  if (getCachedRunEvents(options.runId).some((event) => TERMINAL_EVENTS.has(event.type))) {
    options.onEnlace({ estado: "encerrado", motivo: "terminal" });
    return;
  }

  let retryMs = 1_000;
  let tentativa = 0;
  // O servidor fecha o gerador ao emitir o evento terminal. Se a conexão terminar limpa
  // duas vezes seguidas sem entregar nada, a execução já acabou antes desta conexão
  // existir — insistir aqui é o que fazia uma página de execução concluída reabrir o
  // stream a cada 15 segundos, para sempre.
  let fechamentosVazios = 0;

  while (!options.signal.aborted) {
    const cursor = cursors.get(options.runId) || null;
    const params = new URLSearchParams({ partition_id: options.partitionId });
    if (cursor) params.set("cursor", cursor);
    options.onEnlace(
      tentativa === 0
        ? { estado: "conectando" }
        : { estado: "reconectando", tentativa, proximaEmMs: 0 },
    );
    try {
      const response = await fetch(
        `${API_BASE}/runs/${encodeURIComponent(options.runId)}/events?${params}`,
        {
          headers: {
            Accept: "text/event-stream",
            ...(cursor ? { "Last-Event-ID": cursor } : {}),
          },
          cache: "no-store",
          signal: options.signal,
        },
      );
      if (!response.ok) throw new Error(`Falha no stream SSE (${response.status}).`);
      const antes = getCachedRunEvents(options.runId).length;
      options.onSinal(Date.now());
      options.onEnlace({ estado: "ativo", silencioMs: 0 });
      retryMs = 1_000;
      tentativa = 0;
      const terminal = await consume(response, options);
      if (terminal) {
        options.onEnlace({ estado: "encerrado", motivo: "terminal" });
        return;
      }
      const depois = getCachedRunEvents(options.runId).length;
      fechamentosVazios = depois === antes ? fechamentosVazios + 1 : 0;
      if (fechamentosVazios >= 2) {
        options.onEnlace({ estado: "encerrado", motivo: "terminal" });
        return;
      }
    } catch (error) {
      if (options.signal.aborted) {
        options.onEnlace({ estado: "encerrado", motivo: "abortado" });
        return;
      }
      options.onError(error instanceof Error ? error : new Error(String(error)));
    }
    if (options.signal.aborted) {
      options.onEnlace({ estado: "encerrado", motivo: "abortado" });
      return;
    }
    tentativa += 1;
    options.onEnlace({ estado: "reconectando", tentativa, proximaEmMs: retryMs });
    await new Promise<void>((resolve) => window.setTimeout(resolve, retryMs));
    retryMs = Math.min(retryMs * 2, 15_000);
  }
  options.onEnlace({ estado: "encerrado", motivo: "abortado" });
}
