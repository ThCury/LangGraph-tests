from __future__ import annotations

import os
import re
from dataclasses import dataclass

_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]{0,47}$")
_CONSISTENCY_LEVELS = {"ONE", "LOCAL_ONE", "QUORUM", "LOCAL_QUORUM", "ALL"}


@dataclass(frozen=True, slots=True)
class CassandraSettings:
    hosts: tuple[str, ...] = ("localhost",)
    port: int = 9042
    keyspace: str = "agent_platform"
    username: str | None = None
    password: str | None = None
    local_datacenter: str = "datacenter1"
    consistency: str = "LOCAL_QUORUM"
    serial_consistency: str = "LOCAL_SERIAL"
    connect_timeout_seconds: float = 10.0
    request_timeout_seconds: float = 30.0
    replication_factor: int = 1
    attempt_retention_seconds: int = 0
    event_retention_seconds: int = 0
    checkpoint_retention_seconds: int = 0
    idempotency_retention_seconds: int = 86_400
    attempt_bucket_size: int = 250
    event_bucket_size: int = 1_000

    def __post_init__(self) -> None:
        if not self.hosts or any(not host.strip() for host in self.hosts):
            raise ValueError("At least one non-empty Cassandra host is required")
        if not _IDENTIFIER.fullmatch(self.keyspace):
            raise ValueError("Cassandra keyspace must be a safe lowercase identifier")
        if not 1 <= self.port <= 65535:
            raise ValueError("Cassandra port must be between 1 and 65535")
        if self.replication_factor < 1:
            raise ValueError("Replication factor must be positive")
        if not self.local_datacenter.strip():
            raise ValueError("Cassandra local datacenter cannot be empty")
        if min(
            self.attempt_retention_seconds,
            self.event_retention_seconds,
            self.checkpoint_retention_seconds,
        ) < 0:
            raise ValueError("Audit retention values cannot be negative")
        if self.idempotency_retention_seconds < 1:
            raise ValueError("Idempotency retention must be positive")
        if bool(self.username) != bool(self.password):
            raise ValueError("Cassandra username and password must be configured together")
        if self.consistency not in _CONSISTENCY_LEVELS:
            raise ValueError(f"Unsupported Cassandra consistency: {self.consistency}")
        if self.serial_consistency not in {"SERIAL", "LOCAL_SERIAL"}:
            raise ValueError(
                f"Unsupported Cassandra serial consistency: {self.serial_consistency}"
            )
        if self.attempt_bucket_size < 1 or self.event_bucket_size < 1:
            raise ValueError("Cassandra bucket sizes must be positive")

    @classmethod
    def from_env(cls) -> CassandraSettings:
        hosts = tuple(
            value.strip()
            for value in os.getenv("CASSANDRA_HOSTS", "localhost").split(",")
            if value.strip()
        )
        return cls(
            hosts=hosts,
            port=int(os.getenv("CASSANDRA_PORT", "9042")),
            keyspace=os.getenv("CASSANDRA_KEYSPACE", "agent_platform"),
            username=os.getenv("CASSANDRA_USERNAME") or None,
            password=os.getenv("CASSANDRA_PASSWORD") or None,
            local_datacenter=os.getenv(
                "CASSANDRA_LOCAL_DC",
                os.getenv("CASSANDRA_LOCAL_DATACENTER", "datacenter1"),
            ),
            consistency=os.getenv("CASSANDRA_CONSISTENCY", "LOCAL_QUORUM").upper(),
            serial_consistency=os.getenv(
                "CASSANDRA_SERIAL_CONSISTENCY", "LOCAL_SERIAL"
            ).upper(),
            connect_timeout_seconds=float(os.getenv("CASSANDRA_CONNECT_TIMEOUT_SECONDS", "10")),
            request_timeout_seconds=float(os.getenv("CASSANDRA_REQUEST_TIMEOUT_SECONDS", "30")),
            replication_factor=int(os.getenv("CASSANDRA_REPLICATION_FACTOR", "1")),
            attempt_retention_seconds=int(
                os.getenv("CASSANDRA_ATTEMPT_RETENTION_SECONDS", "0")
            ),
            event_retention_seconds=_retention_seconds("EVENT", 0),
            checkpoint_retention_seconds=_retention_seconds("CHECKPOINT", 0),
            idempotency_retention_seconds=int(
                os.getenv("CASSANDRA_IDEMPOTENCY_RETENTION_SECONDS", "86400")
            ),
            attempt_bucket_size=int(os.getenv("ATTEMPTS_PER_BUCKET", "250")),
            event_bucket_size=int(os.getenv("EVENTS_PER_BUCKET", "1000")),
        )


def _retention_seconds(prefix: str, default: int) -> int:
    seconds = os.getenv(f"CASSANDRA_{prefix}_RETENTION_SECONDS")
    if seconds is not None:
        return int(seconds)
    days = os.getenv(f"{prefix}_RETENTION_DAYS")
    return int(days) * 86_400 if days is not None else default
