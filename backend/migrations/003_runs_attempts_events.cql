CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_run_by_id (
    partition_id text,
    pipeline_run_id uuid,
    pipeline_id text,
    pipeline_version int,
    run_number bigint,
    requested_by text,
    input_json text,
    input_hash text,
    snapshot_json text,
    status text,
    current_nodes set<text>,
    created_at timestamp,
    started_at timestamp,
    finished_at timestamp,
    duration_ms bigint,
    input_tokens bigint,
    output_tokens bigint,
    total_tokens bigint,
    token_source text,
    estimated_cost decimal,
    currency text,
    cancellation_requested_at timestamp,
    cancelled_by text,
    error_json text,
    last_event_seq bigint,
    last_execution_seq bigint,
    last_projected_seq bigint,
    fence_token bigint,
    PRIMARY KEY ((partition_id, pipeline_run_id))
);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_runs_by_pipeline_bucket (
    partition_id text,
    pipeline_id text,
    month_bucket text,
    started_at timestamp,
    pipeline_run_id uuid,
    pipeline_version int,
    run_number bigint,
    status text,
    requested_by text,
    finished_at timestamp,
    duration_ms bigint,
    total_tokens bigint,
    PRIMARY KEY ((partition_id, pipeline_id, month_bucket), started_at, pipeline_run_id)
) WITH CLUSTERING ORDER BY (started_at DESC, pipeline_run_id ASC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_runs_by_partition_bucket (
    partition_id text,
    month_bucket text,
    started_at timestamp,
    pipeline_run_id uuid,
    pipeline_id text,
    pipeline_version int,
    run_number bigint,
    status text,
    requested_by text,
    finished_at timestamp,
    duration_ms bigint,
    total_tokens bigint,
    PRIMARY KEY ((partition_id, month_bucket), started_at, pipeline_run_id)
) WITH CLUSTERING ORDER BY (started_at DESC, pipeline_run_id ASC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_runs_by_status_bucket (
    partition_id text,
    status text,
    day_bucket text,
    started_at timestamp,
    pipeline_run_id uuid,
    pipeline_id text,
    pipeline_version int,
    run_number bigint,
    finished_at timestamp,
    duration_ms bigint,
    total_tokens bigint,
    PRIMARY KEY ((partition_id, status, day_bucket), started_at, pipeline_run_id)
) WITH CLUSTERING ORDER BY (started_at DESC, pipeline_run_id ASC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_runs_by_dimension_bucket (
    partition_id text,
    dimension_type text,
    dimension_value text,
    month_bucket text,
    started_at timestamp,
    pipeline_run_id uuid,
    pipeline_id text,
    status text,
    total_tokens bigint,
    PRIMARY KEY ((partition_id, dimension_type, dimension_value, month_bucket), started_at, pipeline_run_id)
) WITH CLUSTERING ORDER BY (started_at DESC, pipeline_run_id ASC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.node_attempts_by_run_bucket (
    partition_id text,
    pipeline_run_id uuid,
    bucket_no int,
    execution_seq bigint,
    attempt_no int,
    node_execution_id uuid,
    visit_no int,
    iteration_no int,
    node_id text,
    node_version int,
    agent_id text,
    agent_version int,
    llm_config_id text,
    llm_config_version int,
    provider text,
    model text,
    provider_model_version text,
    provider_request_id text,
    status text,
    retry_reason text,
    retryable boolean,
    fence_token bigint,
    prompt_original text,
    prompt_effective text,
    prompt_hash text,
    prompt_size_bytes int,
    prompt_content_ref text,
    prompt_mime_type text,
    user_input_included boolean,
    response_raw text,
    response_json text,
    response_hash text,
    response_size_bytes int,
    response_content_ref text,
    response_mime_type text,
    validation_errors list<text>,
    input_tokens bigint,
    output_tokens bigint,
    total_tokens bigint,
    token_source text,
    estimated_cost decimal,
    currency text,
    pricing_version text,
    queued_at timestamp,
    started_at timestamp,
    first_token_at timestamp,
    finished_at timestamp,
    duration_ms bigint,
    error_json text,
    PRIMARY KEY ((partition_id, pipeline_run_id, bucket_no), execution_seq, attempt_no, node_execution_id, fence_token)
) WITH CLUSTERING ORDER BY (execution_seq ASC, attempt_no ASC, node_execution_id ASC, fence_token DESC)
AND default_time_to_live = 0;

CREATE TABLE IF NOT EXISTS {{keyspace}}.events_by_run_bucket (
    partition_id text,
    pipeline_run_id uuid,
    bucket_no int,
    event_seq bigint,
    event_id uuid,
    event_type text,
    occurred_at timestamp,
    node_execution_id uuid,
    payload_json text,
    fence_token bigint,
    PRIMARY KEY ((partition_id, pipeline_run_id, bucket_no), event_seq, event_id)
) WITH CLUSTERING ORDER BY (event_seq ASC, event_id ASC)
AND default_time_to_live = 0;

CREATE TABLE IF NOT EXISTS {{keyspace}}.graph_checkpoints_by_run (
    partition_id text,
    pipeline_run_id uuid,
    checkpoint_seq bigint,
    state_version int,
    state_json text,
    next_nodes set<text>,
    created_at timestamp,
    fence_token bigint,
    PRIMARY KEY ((partition_id, pipeline_run_id), fence_token, checkpoint_seq)
) WITH CLUSTERING ORDER BY (fence_token DESC, checkpoint_seq DESC)
AND default_time_to_live = 0;
