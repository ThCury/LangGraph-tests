import { API_BASE } from "../api/client";
import type { RunEvent } from "../types";

interface StreamOptions {
  partitionId: string;
  runId: string;
  signal: AbortSignal;
  onEvent: (event: RunEvent) => void;
  onConnection: (connected: boolean) => void;
  onError: (error: Error) => void;
}

const cursors = new Map<string, string>();
const eventCache = new Map<string, RunEvent[]>();

export function getCachedRunEvents(runId: string): RunEvent[] {
  return [...(eventCache.get(runId) || [])];
}

function cacheEvent(runId: string, event: RunEvent): void {
  const events = getCachedRunEvents(runId);
  if (!events.some((item) => item.event_id === event.event_id)) events.push(event);
  eventCache.set(runId, events.slice(-500));
}

function parseBlock(block: string): { id?: string; event?: string; data?: string } {
  const result: { id?: string; event?: string; data?: string } = {};
  const data: string[] = [];
  for (const line of block.split(/\r?\n/)) {
    if (!line || line.startsWith(":")) continue;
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
    options.onConnection(false);
    return;
  }
  let retryMs = 1_000;
  while (!options.signal.aborted) {
    const cursor = cursors.get(options.runId) || null;
    const params = new URLSearchParams({ partition_id: options.partitionId });
    if (cursor) params.set("cursor", cursor);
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
      options.onConnection(true);
      retryMs = 1_000;
      const terminal = await consume(response, options);
      if (terminal) {
        options.onConnection(false);
        return;
      }
    } catch (error) {
      if (options.signal.aborted) return;
      options.onConnection(false);
      options.onError(error instanceof Error ? error : new Error(String(error)));
    }
    if (!options.signal.aborted) {
      await new Promise<void>((resolve) => window.setTimeout(resolve, retryMs));
      retryMs = Math.min(retryMs * 2, 15_000);
    }
  }
}
