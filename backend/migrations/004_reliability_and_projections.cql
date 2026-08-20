CREATE TABLE IF NOT EXISTS {{keyspace}}.run_request_by_idempotency (
    partition_id text,
    idempotency_key text,
    request_hash text,
    pipeline_run_id uuid,
    created_at timestamp,
    expires_at timestamp,
    PRIMARY KEY ((partition_id, idempotency_key))
);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_run_sequence_by_id (
    partition_id text,
    pipeline_id text,
    last_run_number bigint,
    updated_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_id))
);

CREATE TABLE IF NOT EXISTS {{keyspace}}.run_event_sequence_by_id (
    partition_id text,
    pipeline_run_id uuid,
    last_event_seq bigint,
    fence_token bigint,
    updated_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_run_id))
);

CREATE TABLE IF NOT EXISTS {{keyspace}}.run_lease_by_id (
    partition_id text,
    pipeline_run_id uuid,
    worker_id text,
    lease_id uuid,
    fence_token bigint,
    acquired_at timestamp,
    heartbeat_at timestamp,
    expires_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_run_id))
);

CREATE TABLE IF NOT EXISTS {{keyspace}}.run_projection_offset_by_id (
    partition_id text,
    pipeline_run_id uuid,
    last_projected_seq bigint,
    updated_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_run_id))
);

CREATE TABLE IF NOT EXISTS {{keyspace}}.node_usage_by_run (
    partition_id text,
    pipeline_run_id uuid,
    node_id text,
    visits int,
    attempts int,
    input_tokens bigint,
    output_tokens bigint,
    total_tokens bigint,
    duration_ms bigint,
    last_execution_seq bigint,
    updated_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_run_id), node_id)
);
