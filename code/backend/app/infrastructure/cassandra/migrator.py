from __future__ import annotations

import argparse
import hashlib
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import CassandraSettings
from .lwt import first_row
from .session import CassandraSession, create_session

_MIGRATION_NAME = re.compile(r"^(\d+)_.*\.cql$")


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    filename: str
    checksum: str
    statements: tuple[str, ...]


def discover_migrations(directory: Path, settings: CassandraSettings) -> list[Migration]:
    migrations: list[Migration] = []
    seen: set[int] = set()
    for path in sorted(directory.glob("*.cql")):
        match = _MIGRATION_NAME.match(path.name)
        if not match:
            continue
        version = int(match.group(1))
        if version in seen:
            raise ValueError(f"Duplicate migration version: {version}")
        seen.add(version)
        raw = path.read_text(encoding="utf-8")
        local_datacenter = settings.local_datacenter.replace("'", "''")
        rendered = (
            raw.replace("{{keyspace}}", settings.keyspace)
            .replace("{{replication_factor}}", str(settings.replication_factor))
            .replace("{{local_datacenter}}", local_datacenter)
        )
        migrations.append(
            Migration(
                version=version,
                filename=path.name,
                checksum=hashlib.sha256(raw.encode("utf-8")).hexdigest(),
                statements=tuple(split_cql(rendered)),
            )
        )
    return migrations


def split_cql(source: str) -> list[str]:
    """Split migration CQL without breaking semicolons inside quoted strings."""

    statements: list[str] = []
    buffer: list[str] = []
    quoted = False
    for raw_line in source.splitlines():
        line = raw_line.split("--", 1)[0]
        for char in line + "\n":
            if char == "'":
                quoted = not quoted
            if char == ";" and not quoted:
                statement = "".join(buffer).strip()
                if statement:
                    statements.append(statement)
                buffer.clear()
            else:
                buffer.append(char)
    tail = "".join(buffer).strip()
    if tail:
        statements.append(tail)
    return statements


def apply_migrations(
    session: CassandraSession,
    settings: CassandraSettings,
    directory: Path,
) -> list[int]:
    applied_now: list[int] = []
    for migration in discover_migrations(directory, settings):
        existing = _existing_migration(session, settings.keyspace, migration.version)
        if existing:
            checksum = _row_value(existing, "checksum")
            if checksum != migration.checksum:
                raise RuntimeError(
                    f"Migration {migration.filename} changed after it was applied"
                )
            continue
        for statement in migration.statements:
            session.execute(statement)
        result = session.execute(
            f"INSERT INTO {settings.keyspace}.schema_migrations "
            "(version, filename, checksum, applied_at) VALUES (%s, %s, %s, %s) "
            "IF NOT EXISTS",
            (migration.version, migration.filename, migration.checksum, datetime.now(UTC)),
        )
        row = first_row(result)
        if row is not None and not bool(_row_value(row, "[applied]", True)):
            current = _existing_migration(session, settings.keyspace, migration.version)
            if not current or _row_value(current, "checksum") != migration.checksum:
                raise RuntimeError(f"Concurrent migration conflict at version {migration.version}")
        applied_now.append(migration.version)
    return applied_now


def _existing_migration(session: CassandraSession, keyspace: str, version: int) -> Any | None:
    try:
        result = session.execute(
            f"SELECT version, checksum FROM {keyspace}.schema_migrations WHERE version = %s",
            (version,),
        )
    except Exception:  # schema table is created by migration 001
        return None
    return first_row(result)


def _row_value(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    return getattr(row, key.replace("[", "").replace("]", ""), default)


def main() -> None:  # pragma: no cover - exercised in the migration container
    parser = argparse.ArgumentParser(description="Apply Cassandra CQL migrations")
    parser.add_argument("--directory", type=Path, default=Path(__file__).parents[3] / "migrations")
    args = parser.parse_args()
    settings = CassandraSettings.from_env()
    cluster, session = create_session(settings)
    try:
        versions = apply_migrations(session, settings, args.directory)
        print(f"Applied Cassandra migrations: {versions or 'none'}")
    finally:
        session.shutdown()
        cluster.shutdown()


if __name__ == "__main__":
    main()
