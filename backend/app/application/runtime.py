"""Composicao das dependencias de producao da API e do worker."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from app.application.cassandra_store import CassandraRunStore
from app.application.configuration.catalog import Catalog, CatalogLoader
from app.application.configuration.seeder import CatalogSeeder
from app.application.services import ExecutionService
from app.core.settings import Settings
from app.infrastructure.cassandra import CassandraSettings, create_session
from app.infrastructure.messaging.rabbitmq import RabbitMQBroker


@dataclass
class BackendRuntime:
    settings: Settings
    catalog: Catalog
    store: CassandraRunStore
    broker: RabbitMQBroker
    execution_service: ExecutionService
    cluster: Any
    cassandra_session: Any

    @classmethod
    async def create(cls, settings: Settings) -> BackendRuntime:
        config_dir = resolve_config_dir(settings.config_dir)
        catalog = CatalogLoader(config_dir, partition_id=settings.partition_id).load()
        cassandra_settings = replace(
            CassandraSettings.from_env(),
            hosts=tuple(settings.cassandra_contact_points),
            port=settings.cassandra_port,
            keyspace=settings.cassandra_keyspace,
            username=settings.cassandra_username,
            password=(
                settings.cassandra_password.get_secret_value()
                if settings.cassandra_password is not None
                else None
            ),
            local_datacenter=settings.cassandra_local_dc,
            consistency=settings.cassandra_consistency.upper(),
            serial_consistency=settings.cassandra_serial_consistency.upper(),
            replication_factor=settings.cassandra_replication_factor,
            connect_timeout_seconds=settings.cassandra_connect_timeout_seconds,
            request_timeout_seconds=settings.cassandra_request_timeout_seconds,
            attempt_retention_seconds=settings.attempt_retention_days * 86_400,
            attempt_bucket_size=settings.attempts_per_bucket,
            event_bucket_size=settings.events_per_bucket,
            event_retention_seconds=settings.event_retention_days * 86_400,
            checkpoint_retention_seconds=settings.checkpoint_retention_days * 86_400,
            idempotency_retention_seconds=settings.idempotency_retention_seconds,
        )
        cluster, session = await asyncio.to_thread(create_session, cassandra_settings)
        broker = RabbitMQBroker(settings)
        try:
            if settings.seed_catalog_on_startup:
                await CatalogSeeder(session, settings.cassandra_keyspace).seed(catalog)
            await broker.connect()
        except Exception:
            await asyncio.to_thread(cluster.shutdown)
            raise
        store = CassandraRunStore(
            session,
            settings.cassandra_keyspace,
            event_bucket_size=settings.events_per_bucket,
            attempt_bucket_size=settings.attempts_per_bucket,
            event_ttl_seconds=cassandra_settings.event_retention_seconds,
            attempt_ttl_seconds=cassandra_settings.attempt_retention_seconds,
            checkpoint_ttl_seconds=cassandra_settings.checkpoint_retention_seconds,
            idempotency_ttl_seconds=cassandra_settings.idempotency_retention_seconds,
        )
        service = ExecutionService(
            catalog,
            store,
            broker,
            inline_payload_max_bytes=settings.inline_payload_max_bytes,
        )
        return cls(
            settings=settings,
            catalog=catalog,
            store=store,
            broker=broker,
            execution_service=service,
            cluster=cluster,
            cassandra_session=session,
        )

    async def close(self) -> None:
        await self.broker.close()
        await asyncio.to_thread(self.cluster.shutdown)

    async def readiness(self) -> dict[str, bool]:
        checks = {"application": True, "catalog": bool(self.catalog.pipelines)}
        try:
            await asyncio.wait_for(
                asyncio.to_thread(
                    self.cassandra_session.execute,
                    "SELECT release_version FROM system.local",
                ),
                timeout=2,
            )
            checks["cassandra"] = True
        except Exception:
            checks["cassandra"] = False
        connection = getattr(self.broker, "_connection", None)
        checks["rabbitmq"] = bool(connection and not connection.is_closed)
        return checks


def resolve_config_dir(configured: str) -> Path:
    requested = Path(configured)
    if requested.exists():
        return requested
    repository_config = Path(__file__).resolve().parents[3] / "config"
    if repository_config.exists():
        return repository_config
    raise FileNotFoundError(
        f"Diretorio de configuracao nao encontrado: {requested} ou {repository_config}"
    )
