CREATE TABLE IF NOT EXISTS {{keyspace}}.llm_config_versions_by_id (
    partition_id text,
    llm_config_id text,
    version int,
    name text,
    provider text,
    model text,
    endpoint text,
    credential_ref text,
    parameters_json text,
    checksum text,
    created_by text,
    created_at timestamp,
    PRIMARY KEY ((partition_id, llm_config_id), version)
) WITH CLUSTERING ORDER BY (version DESC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.agent_versions_by_id (
    partition_id text,
    agent_id text,
    version int,
    name text,
    description text,
    system_prompt text,
    extra_prompts list<text>,
    response_schema_json text,
    retry_policy_json text,
    checksum text,
    created_by text,
    created_at timestamp,
    PRIMARY KEY ((partition_id, agent_id), version)
) WITH CLUSTERING ORDER BY (version DESC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.node_versions_by_id (
    partition_id text,
    node_id text,
    version int,
    name text,
    agent_id text,
    agent_version int,
    llm_config_id text,
    llm_config_version int,
    context_policy_json text,
    timeout_seconds double,
    checksum text,
    created_by text,
    created_at timestamp,
    PRIMARY KEY ((partition_id, node_id), version)
) WITH CLUSTERING ORDER BY (version DESC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipeline_versions_by_id (
    partition_id text,
    pipeline_id text,
    version int,
    name text,
    kind text,
    graph_json text,
    limits_json text,
    snapshot_json text,
    checksum text,
    created_by text,
    created_at timestamp,
    published_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_id), version)
) WITH CLUSTERING ORDER BY (version DESC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.pipelines_by_partition (
    partition_id text,
    updated_at timestamp,
    pipeline_id text,
    name text,
    published_version int,
    kind text,
    checksum text,
    PRIMARY KEY (partition_id, updated_at, pipeline_id)
) WITH CLUSTERING ORDER BY (updated_at DESC, pipeline_id ASC);

CREATE TABLE IF NOT EXISTS {{keyspace}}.published_version_by_pipeline (
    partition_id text,
    pipeline_id text,
    version int,
    checksum text,
    published_by text,
    published_at timestamp,
    PRIMARY KEY ((partition_id, pipeline_id))
);
