"""Casos de uso REST para catalogo, execucoes, auditoria e cancelamento."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from app.application.commands import RunPipelineCommand
from app.application.configuration.catalog import Catalog
from app.application.errors import (
    BrokerUnavailableError,
    DependencyUnavailableError,
    InvalidRequestError,
    NotFoundError,
    PayloadTooLargeError,
)
from app.application.models import (
    AttemptRecord,
    EventRecord,
    PipelineSummary,
    RunFilters,
    RunPage,
    RunRecord,
)
from app.application.ports import CommandPublisher, RunStore
from app.domain import PipelineStatus


class ExecutionService:
    def __init__(
        self,
        catalog: Catalog,
        store: RunStore,
        publisher: CommandPublisher,
        *,
        inline_payload_max_bytes: int = 262_144,
    ) -> None:
        self.catalog = catalog
        self.store = store
        self.publisher = publisher
        self.inline_payload_max_bytes = inline_payload_max_bytes
        partitions = {
            definition.partition_id for definition in self.catalog.pipelines.values()
        }
        self.partition_id = next(iter(partitions), "default")

    def list_pipelines(self, partition_id: str) -> list[PipelineSummary]:
        self._validate_partition(partition_id)
        values: list[PipelineSummary] = []
        for definition in self.catalog.pipelines.values():
            nodes: list[dict[str, Any]] = []
            for node in definition.nodes:
                agent = self.catalog.agents.get((node.agent_id, node.agent_version))
                llm = self.catalog.llms.get((node.llm_config_id, node.llm_config_version))
                nodes.append(
                    {
                        "id": node.node_id,
                        "name": node.name,
                        "kind": node.node_kind.value,
                        "agent": agent.name if agent is not None else None,
                        "agent_id": agent.agent_id if agent is not None else None,
                        "model": llm.model if llm is not None else None,
                        "llm_config_id": llm.llm_config_id if llm is not None else None,
                        "outcome": node.outcome,
                        "reads": list(node.reads),
                        "writes": node.writes,
                        "expression": node.expression,
                        "max_visits": node.max_visits,
                    }
                )
            values.append(
                PipelineSummary(
                    partition_id=partition_id,
                    pipeline_id=definition.pipeline_id,
                    version=definition.version,
                    name=definition.name,
                    description="",
                    kind=definition.kind.value,
                    nodes=nodes,
                    edges=[edge.model_dump(mode="json") for edge in definition.edges],
                    updated_at=definition.created_at,
                )
            )
        values.sort(key=lambda item: (item.name.lower(), -item.version))
        return values

    async def start_run(
        self,
        *,
        partition_id: str,
        pipeline_id: str,
        pipeline_version: int,
        input_value: Any,
        idempotency_key: str,
        requested_by: str,
    ) -> RunRecord:
        self._validate_partition(partition_id)
        try:
            definition = self.catalog.pipeline(pipeline_id, pipeline_version)
        except KeyError as exc:
            raise NotFoundError(str(exc)) from exc

        input_json = _canonical_json(input_value)
        if len(input_json.encode("utf-8")) > self.inline_payload_max_bytes:
            raise PayloadTooLargeError(
                f"A entrada excede {self.inline_payload_max_bytes} bytes"
            )
        request_hash = _hash_json(
            {
                "partition_id": partition_id,
                "pipeline_id": pipeline_id,
                "pipeline_version": pipeline_version,
                "input": input_value,
                "requested_by": requested_by,
            }
        )
        candidate_id = uuid4()
        created, pipeline_run_id = await self.store.reserve_idempotency(
            partition_id,
            idempotency_key,
            request_hash,
            candidate_id,
        )
        if not created:
            existing = await self.store.get_run(partition_id, pipeline_run_id)
            if existing is not None:
                if existing.status is PipelineStatus.QUEUED:
                    await self._ensure_queued_event(existing)
                    await self._publish(existing)
                return existing
            # Repara o intervalo entre o LWT da chave e a criacao da run. Como o
            # hash foi validado pelo repositorio, este request contem o mesmo
            # payload da reserva original e pode concluir a operacao com o UUID
            # ja reservado.

        run_number = await self.store.next_run_number(partition_id, pipeline_id)
        run = RunRecord(
            partition_id=partition_id,
            pipeline_run_id=pipeline_run_id,
            pipeline_id=pipeline_id,
            pipeline_version=pipeline_version,
            run_number=run_number,
            requested_by=requested_by,
            input=input_value,
            input_hash=hashlib.sha256(input_json.encode("utf-8")).hexdigest(),
            snapshot=_snapshot(self.catalog, definition),
        )
        if not await self.store.create_run(run):
            existing = await self.store.get_run(partition_id, pipeline_run_id)
            if existing:
                if existing.status is PipelineStatus.QUEUED:
                    await self._ensure_queued_event(existing)
                    await self._publish(existing)
                return existing
            raise DependencyUnavailableError("Nao foi possivel persistir a execucao")

        await self._ensure_queued_event(run)
        await self._publish(run)
        return await self.get_run(partition_id, pipeline_run_id)

    async def list_runs(
        self,
        partition_id: str,
        filters: RunFilters,
        *,
        page_size: int = 50,
        cursor: str | None = None,
    ) -> RunPage:
        self._validate_partition(partition_id)
        try:
            cursor_key = _decode_page_cursor(cursor)
        except ValueError as exc:
            raise InvalidRequestError(str(exc)) from exc
        effective_filters = filters
        if cursor_key is not None:
            cursor_time, _ = cursor_key
            upper = (
                min(filters.started_to, cursor_time)
                if filters.started_to is not None
                else cursor_time
            )
            effective_filters = filters.model_copy(update={"started_to": upper})
        values = await self.store.list_runs(
            partition_id,
            effective_filters,
            limit=max(page_size * 3, page_size + 1),
        )
        values.sort(key=lambda item: str(item.pipeline_run_id))
        values.sort(key=lambda item: item.started_at or item.created_at, reverse=True)
        if cursor_key is not None:
            cursor_time, cursor_run_id = cursor_key
            values = [
                item
                for item in values
                if (item.started_at or item.created_at) < cursor_time
                or (
                    (item.started_at or item.created_at) == cursor_time
                    and str(item.pipeline_run_id) > str(cursor_run_id)
                )
            ]
        selected = values[:page_size]
        next_cursor = (
            _encode_page_cursor(selected[-1])
            if selected and len(values) > page_size
            else None
        )
        return RunPage(items=selected, next_cursor=next_cursor)

    async def get_run(self, partition_id: str, pipeline_run_id: UUID) -> RunRecord:
        self._validate_partition(partition_id)
        run = await self.store.get_run(partition_id, pipeline_run_id)
        if run is None:
            raise NotFoundError("Execucao nao encontrada")
        return run

    async def list_attempts(
        self, partition_id: str, pipeline_run_id: UUID
    ) -> list[AttemptRecord]:
        await self.get_run(partition_id, pipeline_run_id)
        return await self.store.list_attempts(partition_id, pipeline_run_id)

    async def cancel_run(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        *,
        requested_by: str,
    ) -> RunRecord:
        run = await self.get_run(partition_id, pipeline_run_id)
        if run.status in {
            PipelineStatus.CANCELLING,
            PipelineStatus.CANCELLED,
            PipelineStatus.COMPLETED,
            PipelineStatus.FAILED,
        }:
            return run
        changed = await self.store.request_cancel(
            partition_id,
            pipeline_run_id,
            datetime.now(UTC),
            requested_by,
        )
        current = await self.get_run(partition_id, pipeline_run_id)
        if changed:
            try:
                await self.store.append_event(
                    partition_id,
                    pipeline_run_id,
                    "pipeline_cancelling",
                    {"requested_by": requested_by},
                    current.fence_token,
                )
            except Exception:
                # O CAS do status e a fonte de verdade. Se o worker trocou o
                # fence ao mesmo tempo, ele emitira este evento ao cancelar.
                pass
        return current

    async def events_after(
        self,
        partition_id: str,
        pipeline_run_id: UUID,
        after_sequence: int,
    ) -> list[EventRecord]:
        await self.get_run(partition_id, pipeline_run_id)
        return await self.store.list_events_after(
            partition_id, pipeline_run_id, after_sequence
        )

    async def _publish(self, run: RunRecord) -> None:
        try:
            await self.publisher.publish_run(
                RunPipelineCommand(
                    partition_id=run.partition_id,
                    pipeline_run_id=run.pipeline_run_id,
                    pipeline_id=run.pipeline_id,
                    pipeline_version=run.pipeline_version,
                    fence_token=run.fence_token,
                )
            )
        except Exception as exc:
            raise BrokerUnavailableError(
                "Execucao salva como queued, mas o broker esta indisponivel; "
                "repita a mesma Idempotency-Key para republicar",
                pipeline_run_id=run.pipeline_run_id,
            ) from exc

    async def _ensure_queued_event(self, run: RunRecord) -> None:
        if not await self.store.set_event_fence(
            run.partition_id, run.pipeline_run_id, run.fence_token
        ):
            raise DependencyUnavailableError("Nao foi possivel inicializar os eventos")
        existing = await self.store.list_events_after(
            run.partition_id, run.pipeline_run_id, 0, limit=500
        )
        queued_existing = next(
            (event for event in existing if event.type == "pipeline_queued"), None
        )
        if queued_existing is not None:
            # Repara o crash entre append_event e a atualizacao do high-water da
            # run. A projecao monotona torna esta chamada segura em retries.
            await self.store.update_totals(
                run.partition_id,
                run.pipeline_run_id,
                input_tokens=run.usage.input_tokens,
                output_tokens=run.usage.output_tokens,
                total_tokens=run.usage.total_tokens,
                token_source=run.usage.source.value,
                last_event_seq=queued_existing.event_seq,
                fence_token=run.fence_token,
            )
            return
        queued = await self.store.append_event(
            run.partition_id,
            run.pipeline_run_id,
            "pipeline_queued",
            {
                "pipeline_id": run.pipeline_id,
                "pipeline_version": run.pipeline_version,
                "run_number": run.run_number,
            },
            run.fence_token,
        )
        await self.store.update_totals(
            run.partition_id,
            run.pipeline_run_id,
            input_tokens=run.usage.input_tokens,
            output_tokens=run.usage.output_tokens,
            total_tokens=run.usage.total_tokens,
            token_source=run.usage.source.value,
            last_event_seq=queued.event_seq,
            fence_token=run.fence_token,
        )

    def _validate_partition(self, partition_id: str) -> None:
        if partition_id != self.partition_id:
            raise InvalidRequestError(
                f"partition_id invalido; esta instancia atende somente {self.partition_id!r}"
            )


def _snapshot(catalog: Catalog, definition: Any) -> dict[str, Any]:
    agents: dict[str, Any] = {}
    llms: dict[str, Any] = {}
    for node in definition.nodes:
        # Estados determinísticos (verificacao, final) não têm agente nem LLM: o
        # snapshot registra apenas o que existe.
        agent = catalog.agents.get((node.agent_id, node.agent_version))
        llm = catalog.llms.get((node.llm_config_id, node.llm_config_version))
        if agent is not None:
            agents[f"{agent.agent_id}@{agent.version}"] = agent.model_dump(mode="json")
        if llm is not None:
            llms[f"{llm.llm_config_id}@{llm.version}"] = llm.model_dump(mode="json")
    return {
        "schema_version": 1,
        "pipeline": definition.model_dump(mode="json"),
        "agents": agents,
        "llms": llms,
    }


def _canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def _hash_json(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value).encode("utf-8")).hexdigest()


def _encode_page_cursor(run: RunRecord) -> str:
    value = run.started_at or run.created_at
    payload = _canonical_json(
        {"started_at": value.isoformat(), "pipeline_run_id": str(run.pipeline_run_id)}
    )
    return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")


def _decode_page_cursor(cursor: str | None) -> tuple[datetime, UUID] | None:
    if not cursor:
        return None
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
        value = datetime.fromisoformat(str(payload["started_at"]).replace("Z", "+00:00"))
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC), UUID(str(payload["pipeline_run_id"]))
    except (KeyError, TypeError, ValueError, UnicodeDecodeError) as exc:
        raise ValueError("Cursor de pagina invalido") from exc
