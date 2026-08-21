from prometheus_client import Counter, Gauge, Histogram

pipeline_runs_total = Counter(
    "pipeline_runs_total",
    "Pipeline runs by terminal status",
    ["status"],
)
pipeline_run_duration_seconds = Histogram(
    "pipeline_run_duration_seconds",
    "Pipeline run duration",
    buckets=(0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 900),
)
node_attempts_total = Counter(
    "node_attempts_total",
    "Node attempts by provider, model and status",
    ["provider", "model", "status"],
)
llm_tokens_total = Counter(
    "llm_tokens_total",
    "LLM tokens by provider, model and direction",
    ["provider", "model", "direction", "source"],
)
active_pipeline_runs = Gauge(
    "active_pipeline_runs",
    "Pipeline runs currently held by this process",
)
