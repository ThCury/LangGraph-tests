from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from ..session import AsyncSession, CassandraSession


class Repository:
    def __init__(self, session: CassandraSession, keyspace: str) -> None:
        if not keyspace.replace("_", "").isalnum() or not keyspace[0].isalpha():
            raise ValueError("Unsafe Cassandra keyspace")
        self.session = AsyncSession(session)
        self.keyspace = keyspace

    def table(self, name: str) -> str:
        return f"{self.keyspace}.{name}"


def row_value(row: Any, key: str, default: Any = None) -> Any:
    if row is None:
        return default
    if isinstance(row, dict):
        return row.get(key, default)
    return getattr(row, key.replace("[", "").replace("]", ""), default)


def rows(result: Any) -> list[Any]:
    return list(result or ())


def as_utc(value: datetime | None) -> datetime | None:
    """Cassandra timestamps are deserialized without tzinfo by the driver."""

    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=UTC)
