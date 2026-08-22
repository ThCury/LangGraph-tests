export const RUN_STATUSES = [
  "queued",
  "running",
  "waiting_approval",
  "completed",
  "failed",
  "cancelling",
  "cancelled",
] as const;

export type RunStatus = (typeof RUN_STATUSES)[number];

/** A API declara `status` como texto livre.
 *
 * Aceitar um valor futuro sem quebrar o build, mantendo o autocomplete, evita que a
 * interface exploda quando o backend ganhar um estado novo. Todo consumidor precisa de
 * um ramo padrão.
 */
export type RunStatusLike = RunStatus | (string & {});

export type NodeStatus =
  | "pending"
  | "running"
  | "completed"
  | "invalid_response"
  | "failed"
  | "cancelled"
  | "skipped";

export type NodeKind = "agente" | "verificacao" | "aprovacao_humana" | "final";

export interface Usage {
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  source?: "provider" | "estimated" | "unavailable" | string;
}

export interface ApiErrorBody {
  type?: string;
  message: string;
  details?: Record<string, unknown> | null;
}

export interface PipelineNode {
  id: string;
  name?: string;
  /** Tipo do estado. Ausente em snapshots antigos. */
  kind?: NodeKind | string;
  agent?: string | null;
  agent_id?: string | null;
  model?: string | null;
  llm_config_id?: string | null;
  /** Desfecho nomeado de um estado final. */
  outcome?: string | null;
  reads?: string[];
  writes?: string | null;
  expression?: string | null;
  max_visits?: number | null;
  /** O servidor só produz "running" aqui; o resto vem das tentativas. */
  status?: "running" | null;
}

export interface RouteCondition {
  field?: string | null;
  equals?: unknown;
  expression?: string | null;
}

export interface PipelineEdge {
  source: string;
  target: string;
  condition?: RouteCondition | null;
}

export interface Pipeline {
  pipeline_id: string;
  name: string;
  description?: string;
  version: number;
  kind?: "single_node" | "chain" | "graph" | string;
  nodes: PipelineNode[];
  edges: PipelineEdge[];
  updated_at?: string;
}

export interface NodeAttempt {
  node_execution_id: string;
  execution_seq?: number;
  node: string;
  node_id?: string;
  agent: string;
  agent_id?: string;
  provider: string;
  model: string;
  attempt: number;
  visit?: number;
  iteration?: number;
  prompt?: string;
  effective_prompt?: string;
  raw_response?: string;
  answer?: unknown;
  validation_error?: string;
  error?: ApiErrorBody | null;
  /** Motivo da retentativa, quando houve. A interface antiga descartava este campo. */
  retry_reason?: string | null;
  retryable?: boolean;
  usage: Usage;
  queued_at?: string | null;
  started_at?: string | null;
  /** Instante do primeiro token: é literalmente "o modelo começou a responder". */
  first_token_at?: string | null;
  finished_at?: string | null;
  duration_ms?: number | null;
  status: NodeStatus | string;
}

export interface PipelineRun {
  pipeline_run_id: string;
  partition_id?: string;
  pipeline_id: string;
  pipeline_name?: string;
  pipeline_version: number;
  run_number: number;
  status: RunStatusLike;
  current_nodes: string[];
  usage: Usage;
  input?: unknown;
  created_at?: string;
  started_at?: string | null;
  finished_at?: string | null;
  duration_ms?: number | null;
  nodes?: PipelineNode[];
  edges?: PipelineEdge[];
  error?: ApiErrorBody | null;
}

export interface RunEvent {
  event_id: string;
  event_seq?: number;
  type: string;
  occurred_at: string;
  pipeline_run_id: string;
  node_id?: string | null;
  data: Record<string, unknown>;
}

export interface RunFilters {
  pipeline_id?: string;
  status?: string;
  started_from?: string;
  started_to?: string;
  model?: string;
  agent?: string;
}

export interface RunPage {
  items: PipelineRun[];
  next_cursor?: string | null;
}

export interface BrokerStatus {
  reachable: boolean;
  queue: string | null;
  /** Só mensagens prontas: a que um worker já pegou não aparece aqui. */
  messages_ready: number | null;
  /** Zero significa que nenhum worker está conectado — nada vai sair da fila. */
  consumers: number | null;
  dead_letter_queue: string | null;
  dead_letter_ready: number | null;
  stale: boolean;
  error: string | null;
}

export interface SystemStatus {
  observed_at: string;
  broker: BrokerStatus;
  checks: Record<string, boolean>;
}
