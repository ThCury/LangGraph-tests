export type RunStatus =
  | "queued"
  | "running"
  | "completed"
  | "failed"
  | "cancelling"
  | "cancelled";

export type NodeStatus =
  | "pending"
  | "running"
  | "completed"
  | "invalid_response"
  | "failed"
  | "cancelled"
  | "skipped";

export interface Usage {
  input_tokens: number;
  output_tokens: number;
  total_tokens: number;
  source?: "provider" | "estimated" | "unavailable" | string;
}

export interface ApiError {
  type: string;
  message: string;
  details?: Record<string, unknown> | null;
}

export interface PipelineNode {
  id: string;
  name?: string;
  agent?: string;
  agent_id?: string;
  model?: string;
  llm_config_id?: string;
  status?: NodeStatus;
}

export interface PipelineEdge {
  source: string;
  target: string;
  condition?: string | { field: string; equals: unknown };
}

export interface Pipeline {
  pipeline_id: string;
  name: string;
  description?: string;
  version: number;
  published_versions?: number[];
  kind?: "single_node" | "chain" | "graph";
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
  provider: string;
  model: string;
  attempt: number;
  visit?: number;
  prompt?: string;
  effective_prompt?: string;
  raw_response?: string;
  answer?: unknown;
  validation_error?: string;
  error?: ApiError | null;
  usage: Usage;
  queued_at?: string;
  started_at?: string;
  first_token_at?: string;
  finished_at?: string;
  duration_ms?: number;
  status: NodeStatus;
}

export interface PipelineRun {
  pipeline_run_id: string;
  partition_id?: string;
  pipeline_id: string;
  pipeline_name?: string;
  pipeline_version: number;
  run_number: number;
  status: RunStatus;
  current_nodes: string[];
  usage: Usage;
  input?: unknown;
  created_at?: string;
  started_at?: string;
  finished_at?: string | null;
  duration_ms?: number;
  nodes?: PipelineNode[];
  edges?: PipelineEdge[];
  attempts?: NodeAttempt[];
  responses?: NodeAttempt[];
  error?: ApiError | null;
}

export interface RunEvent {
  event_id: string;
  event_seq?: number;
  type: string;
  occurred_at: string;
  pipeline_run_id: string;
  node_id?: string;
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
