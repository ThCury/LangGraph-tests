import type {
  NodeAttempt,
  Pipeline,
  PipelineRun,
  RunPage,
  RunFilters,
} from "../types";

export const API_BASE = (import.meta.env.VITE_API_URL || "/api").replace(/\/$/, "");

class ApiError extends Error {
  constructor(
    message: string,
    public readonly status: number,
    public readonly details?: unknown,
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      Accept: "application/json",
      ...(init?.body ? { "Content-Type": "application/json" } : {}),
      ...init?.headers,
    },
  });

  if (!response.ok) {
    let details: unknown;
    try {
      details = await response.json();
    } catch {
      details = await response.text();
    }
    const message =
      typeof details === "object" && details && "detail" in details
        ? String((details as { detail: unknown }).detail)
        : `A API respondeu com status ${response.status}.`;
    throw new ApiError(message, response.status, details);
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

export function getRun(partitionId: string, runId: string): Promise<PipelineRun> {
  return request<PipelineRun>(
    `/runs/${encodeURIComponent(runId)}${query({ partition_id: partitionId })}`,
  );
}

export async function getRunAttempts(
  partitionId: string,
  runId: string,
): Promise<NodeAttempt[]> {
  const result = await request<NodeAttempt[] | { items: NodeAttempt[] }>(
    `/runs/${encodeURIComponent(runId)}/nodes${query({ partition_id: partitionId })}`,
  );
  return unpack(result);
}

export async function listRuns(
  partitionId: string,
  filters: RunFilters,
): Promise<PipelineRun[]> {
  return (await listRunsPage(partitionId, filters)).items;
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
