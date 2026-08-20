from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from .config import CassandraSettings


class CassandraSession(Protocol):
    """Minimal synchronous Cassandra driver contract used by repositories."""

    default_timeout: float

    def execute(
        self,
        query: str,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any: ...

    def prepare(self, query: str) -> Any: ...

    def shutdown(self) -> None: ...


class AsyncSession:
    """Non-blocking facade for the driver's blocking Session API."""

    def __init__(self, session: CassandraSession) -> None:
        self.raw = session

    async def execute(
        self,
        statement: Any,
        parameters: Sequence[Any] | Mapping[str, Any] | None = None,
    ) -> Any:
        return await asyncio.to_thread(self.raw.execute, statement, parameters)

    async def prepare(self, query: str) -> Any:
        return await asyncio.to_thread(self.raw.prepare, query)


def create_session(settings: CassandraSettings) -> tuple[Any, CassandraSession]:
    """Create a driver cluster/session pair.

    Imports are local so unit tests and migration discovery do not require the
    optional ``cassandra-driver`` package to be installed.
    """

    try:
        from cassandra import ConsistencyLevel
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
        from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
        from cassandra.query import dict_factory
    except ImportError as exc:  # pragma: no cover - depends on optional runtime package
        raise RuntimeError("Install cassandra-driver to connect to Cassandra") from exc

    auth_provider = None
    if settings.username:
        auth_provider = PlainTextAuthProvider(settings.username, settings.password)
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(
            DCAwareRoundRobinPolicy(local_dc=settings.local_datacenter)
        ),
        row_factory=dict_factory,
        request_timeout=settings.request_timeout_seconds,
        consistency_level=getattr(ConsistencyLevel, settings.consistency),
        serial_consistency_level=getattr(
            ConsistencyLevel, settings.serial_consistency
        ),
    )
    cluster = Cluster(
        contact_points=list(settings.hosts),
        port=settings.port,
        auth_provider=auth_provider,
        connect_timeout=settings.connect_timeout_seconds,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )
    session = cluster.connect()
    return cluster, session
