import { registrarDesvio } from "../state/useNow";
import type {
  NodeAttempt,
  Pipeline,
  PipelineRun,
  RunFilters,
  RunPage,
  SystemStatus,
} from "../types";

export const API_BASE = (import.meta.env.VITE_API_URL || "/api").replace(/\/$/, "");

/** Erro da API com o suficiente para a interface decidir o que oferecer.
 *
 * O `code` vem do servidor e é estável: sem ele, distinguir "o broker caiu" de "o
 * Cassandra caiu" exigiria comparar a mensagem em português. O `runId` aparece no 503 de
 * publicação, quando a execução foi salva mas não chegou à fila — é o que permite
 * oferecer "republicar" em vez de perder o rastro da execução.
 */
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code: string | null = null,
    readonly retryable = false,
    readonly runId: string | null = null,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

export interface ErroDescrito {
  titulo: string;
  detalhe?: string;
  acao: "retry" | "recarregar" | "republicar" | "voltar" | "nenhuma";
}

export function descreverErro(erro: unknown): ErroDescrito {
  if (!(erro instanceof ApiError)) {
    const mensagem = erro instanceof Error ? erro.message : String(erro);
    return { titulo: "Sem conexão com a API", detalhe: mensagem, acao: "retry" };
  }
  if (erro.code === "broker_unavailable") {
    return {
      titulo: "Broker indisponível",
      detalhe:
        "A execução foi salva, mas não chegou à fila. Suba o RabbitMQ e republique — " +
        "a mesma chave de idempotência não cria uma execução nova.",
      acao: "republicar",
    };
  }
  switch (erro.status) {
    case 0:
      return { titulo: "Sem conexão com a API", detalhe: erro.message, acao: "retry" };
    case 400:
    case 422:
      return { titulo: "Requisição inválida", detalhe: erro.message, acao: "nenhuma" };
    case 404:
      return {
        titulo: "Não encontrado nesta partição",
        detalhe: erro.message,
        acao: "voltar",
      };
    case 409:
      return { titulo: "O estado mudou", detalhe: erro.message, acao: "retry" };
    case 413:
      return { titulo: "Payload acima do limite", detalhe: erro.message, acao: "nenhuma" };
    case 503:
      return { titulo: "Dependência indisponível", detalhe: erro.message, acao: "retry" };
    default:
      return {
        titulo: erro.status >= 500 ? "Erro no servidor" : "Não foi possível concluir",
        detalhe: erro.message,
        acao: erro.status >= 500 ? "retry" : "nenhuma",
      };
  }
}

const TIMEOUT_LEITURA_MS = 12_000;
const TIMEOUT_ESCRITA_MS = 20_000;

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const escrita = Boolean(init?.method && init.method !== "GET");
  const limite = AbortSignal.timeout(escrita ? TIMEOUT_ESCRITA_MS : TIMEOUT_LEITURA_MS);
  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      ...init,
      signal: init?.signal ? AbortSignal.any([init.signal, limite]) : limite,
      headers: {
        Accept: "application/json",
        ...(init?.body ? { "Content-Type": "application/json" } : {}),
        ...init?.headers,
      },
    });
  } catch (erro) {
    if (erro instanceof DOMException && erro.name === "AbortError" && init?.signal?.aborted) {
      throw erro;
    }
    throw new ApiError(
      "Não foi possível falar com a API.",
      0,
      "network",
      true,
      null,
      erro,
    );
  }

  registrarDesvio(response.headers.get("Date"));

  if (!response.ok) {
    let corpo: unknown;
    try {
      corpo = await response.json();
    } catch {
      corpo = await response.text().catch(() => null);
    }
    const objeto = typeof corpo === "object" && corpo ? (corpo as Record<string, unknown>) : {};
    const mensagem =
      typeof objeto.detail === "string"
        ? objeto.detail
        : `A API respondeu com status ${response.status}.`;
    throw new ApiError(
      mensagem,
      response.status,
      typeof objeto.code === "string" ? objeto.code : null,
      objeto.retryable === true || response.status >= 500,
      typeof objeto.pipeline_run_id === "string" ? objeto.pipeline_run_id : null,
      corpo,
    );
  }

  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}

function query(values: Record<string, string | number | undefined>): string {
  const params = new URLSearchParams();
  Object.entries(values).forEach(([key, value]) => {
    if (value !== undefined && value !== "") params.set(key, String(value));
  });
  const encoded = params.toString();
  return encoded ? `?${encoded}` : "";
}

function unpack<T>(value: T[] | { items: T[] }): T[] {
  return Array.isArray(value) ? value : value.items;
}

export async function listPipelines(partitionId: string): Promise<Pipeline[]> {
  const result = await request<Pipeline[] | { items: Pipeline[] }>(
    `/pipelines${query({ partition_id: partitionId })}`,
  );
  return unpack(result);
}

export async function startRun(
  partitionId: string,
  pipelineId: string,
  pipelineVersion: number,
  input: unknown,
  idempotencyKey: string = crypto.randomUUID(),
): Promise<PipelineRun> {
  return request<PipelineRun>("/runs", {
    method: "POST",
    headers: { "Idempotency-Key": idempotencyKey },
    body: JSON.stringify({
      partition_id: partitionId,
      pipeline_id: pipelineId,
      pipeline_version: pipelineVersion,
      input,
    }),
  });
}

export function getRun(
  partitionId: string,
  runId: string,
  signal?: AbortSignal,
): Promise<PipelineRun> {
  return request<PipelineRun>(
    `/runs/${encodeURIComponent(runId)}${query({ partition_id: partitionId })}`,
    { signal },
  );
}

export async function getRunAttempts(
  partitionId: string,
  runId: string,
  signal?: AbortSignal,
): Promise<NodeAttempt[]> {
  const result = await request<NodeAttempt[] | { items: NodeAttempt[] }>(
    `/runs/${encodeURIComponent(runId)}/nodes${query({ partition_id: partitionId })}`,
    { signal },
  );
  return unpack(result);
}

export async function listRunsPage(
  partitionId: string,
  filters: RunFilters,
  cursor?: string,
): Promise<RunPage> {
  const result = await request<PipelineRun[] | RunPage>(
    `/runs${query({ partition_id: partitionId, ...filters, cursor })}`,
  );
  return Array.isArray(result) ? { items: result, next_cursor: null } : result;
}

export function cancelRun(partitionId: string, runId: string): Promise<PipelineRun> {
  return request<PipelineRun>(
    `/runs/${encodeURIComponent(runId)}/cancel${query({ partition_id: partitionId })}`,
    { method: "POST" },
  );
}

/** Diagnóstico da plataforma: profundidade da fila e consumidores conectados. */
export function getSystemStatus(signal?: AbortSignal): Promise<SystemStatus> {
  return request<SystemStatus>("/system/status", { signal });
}
