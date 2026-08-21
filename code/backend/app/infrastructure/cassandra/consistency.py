from __future__ import annotations

from typing import Any


def statement(query: str, *, quorum: bool = False, serial: bool = False) -> Any:
    """Return a configured driver statement while remaining importable without the driver."""

    try:
        from cassandra import ConsistencyLevel
        from cassandra.query import SimpleStatement
    except ImportError:  # unit-test and documentation environments
        return query
    return SimpleStatement(
        query,
        consistency_level=(
            ConsistencyLevel.LOCAL_QUORUM if quorum else ConsistencyLevel.LOCAL_ONE
        ),
        serial_consistency_level=(ConsistencyLevel.LOCAL_SERIAL if serial else None),
    )
