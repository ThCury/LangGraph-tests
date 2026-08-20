from functools import lru_cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_env: str = "development"
    log_level: str = "INFO"
    api_port: int = 8000
    config_dir: str = "/app/config"
    seed_catalog_on_startup: bool = True

    cassandra_hosts: str = "localhost"
    cassandra_port: int = 9042
    cassandra_keyspace: str = "agent_platform"
    cassandra_username: str | None = None
    cassandra_password: SecretStr | None = None
    cassandra_local_dc: str = "datacenter1"
    cassandra_consistency: str = "LOCAL_ONE"
    cassandra_serial_consistency: str = "LOCAL_SERIAL"
    cassandra_replication_factor: int = 1
    cassandra_connect_timeout_seconds: float = Field(default=10, gt=0)
    cassandra_request_timeout_seconds: float = Field(default=30, gt=0)

    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    run_command_queue: str = "pipeline-runs"
    run_dead_letter_queue: str = "pipeline-runs-dead"

    ollama_base_url: str = "http://localhost:11434"

    node_timeout_seconds: int = 120
    default_max_attempts: int = 2
    default_max_iterations: int = 10
    default_max_total_tokens: int = 100_000
    worker_lease_seconds: int = 60
    worker_heartbeat_seconds: int = 20
    worker_metrics_port: int = Field(default=9101, ge=1, le=65535)
    late_result_grace_seconds: float = Field(default=5, ge=0)

    sse_poll_interval_seconds: float = 0.5
    sse_heartbeat_seconds: int = 15
    events_per_bucket: int = 1_000
    attempts_per_bucket: int = 250
    inline_payload_max_bytes: int = 262_144
    event_retention_days: int = 30
    checkpoint_retention_days: int = 30
    attempt_retention_days: int = 0
    idempotency_retention_seconds: int = Field(default=86_400, ge=1)

    otel_enabled: bool = False
    otel_service_name: str = "agent-platform-api"
    otel_exporter_otlp_endpoint: str = "http://localhost:4317"

    cors_origins: str = "http://localhost:3000"
    partition_id: str = Field(default="default", min_length=1)

    @property
    def cassandra_contact_points(self) -> list[str]:
        return [host.strip() for host in self.cassandra_hosts.split(",") if host.strip()]

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
