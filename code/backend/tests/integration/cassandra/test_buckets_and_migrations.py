from pathlib import Path

import pytest

from app.infrastructure.cassandra.buckets import day_bucket, month_bucket, sequence_bucket
from app.infrastructure.cassandra.config import CassandraSettings
from app.infrastructure.cassandra.migrator import discover_migrations, split_cql

pytestmark = pytest.mark.integration


def test_sequence_buckets_are_bounded() -> None:
    assert sequence_bucket(1) == 0
    assert sequence_bucket(250) == 0
    assert sequence_bucket(251) == 1
    with pytest.raises(ValueError):
        sequence_bucket(0)


def test_time_buckets_use_utc_compatible_iso_names() -> None:
    from datetime import UTC, datetime

    value = datetime(2026, 8, 20, 18, 30, tzinfo=UTC)
    assert month_bucket(value) == "2026-08"
    assert day_bucket(value) == "2026-08-20"


def test_all_migrations_are_ordered_and_rendered() -> None:
    directory = Path(__file__).parents[3] / "migrations"
    settings = CassandraSettings(
        keyspace="test_agent_platform", local_datacenter="custom-dc"
    )
    migrations = discover_migrations(directory, settings)
    assert [item.version for item in migrations] == [1, 2, 3, 4]
    rendered = "\n".join(statement for item in migrations for statement in item.statements)
    assert "{{keyspace}}" not in rendered
    assert "{{local_datacenter}}" not in rendered
    assert "'custom-dc': 1" in rendered
    assert "test_agent_platform.pipeline_run_by_id" in rendered
    assert "tenant_id" not in rendered
    assert "ALLOW FILTERING" not in rendered


def test_split_cql_keeps_semicolon_inside_string() -> None:
    assert split_cql("INSERT INTO x (a) VALUES ('a;b'); SELECT * FROM x;") == [
        "INSERT INTO x (a) VALUES ('a;b')",
        "SELECT * FROM x",
    ]
