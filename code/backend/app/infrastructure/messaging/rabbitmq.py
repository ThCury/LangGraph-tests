import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractRobustConnection

from app.application.commands import RunPipelineCommand
from app.core.settings import Settings

logger = logging.getLogger(__name__)
CommandHandler = Callable[[RunPipelineCommand], Awaitable[None]]


@dataclass(frozen=True)
class QueueSnapshot:
    """Foto da fila de comandos.

    ``messages_ready`` conta apenas mensagens prontas para entrega: a que um worker já
    pegou e ainda não confirmou não aparece aqui. Chamar isso de "pendentes" seria
    impreciso, e é por isso que ``consumers`` vem junto — sem ele não se distingue "não
    tem worker" de "o worker está ocupado".
    """

    reachable: bool
    queue: str
    messages_ready: int | None = None
    consumers: int | None = None
    dead_letter_queue: str | None = None
    dead_letter_ready: int | None = None
    checked_at: float = 0.0
    error: str | None = None


class RabbitMQBroker:
    #: Segundos que uma foto da fila continua válida. Sem cache, cada aba aberta na
    #: interface abriria um canal AMQP a cada poucos segundos.
    SNAPSHOT_TTL_SECONDS = 2.0

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._connection: AbstractRobustConnection | None = None
        self._snapshot: QueueSnapshot | None = None
        self._snapshot_lock = asyncio.Lock()

    async def connect(self) -> None:
        if self._connection and not self._connection.is_closed:
            return
        self._connection = await aio_pika.connect_robust(self.settings.rabbitmq_url)

    async def close(self) -> None:
        if self._connection and not self._connection.is_closed:
            await self._connection.close()

    async def _declare(self):
        await self.connect()
        assert self._connection is not None
        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=1)

        dead_exchange = await channel.declare_exchange(
            "pipeline-runs-dead",
            ExchangeType.DIRECT,
            durable=True,
        )
        dead_queue = await channel.declare_queue(
            self.settings.run_dead_letter_queue,
            durable=True,
        )
        await dead_queue.bind(dead_exchange, routing_key=self.settings.run_dead_letter_queue)

        queue = await channel.declare_queue(
            self.settings.run_command_queue,
            durable=True,
            arguments={
                "x-dead-letter-exchange": dead_exchange.name,
                "x-dead-letter-routing-key": self.settings.run_dead_letter_queue,
            },
        )
        return channel, queue

    async def queue_snapshot(self) -> QueueSnapshot:
        """Profundidade da fila e número de consumidores, com cache curto."""
        agora = time.monotonic()
        atual = self._snapshot
        if atual is not None and agora - atual.checked_at < self.SNAPSHOT_TTL_SECONDS:
            return atual
        async with self._snapshot_lock:
            atual = self._snapshot
            agora = time.monotonic()
            if atual is not None and agora - atual.checked_at < self.SNAPSHOT_TTL_SECONDS:
                return atual
            snapshot = await self._sondar()
            self._snapshot = snapshot
            return snapshot

    async def _sondar(self) -> QueueSnapshot:
        nome = self.settings.run_command_queue
        try:
            await self.connect()
            assert self._connection is not None
            # Canal descartável: declarar passivamente uma fila inexistente fecha o
            # canal, e derrubar o canal de publicação por causa de uma sonda seria pior
            # que não ter a sonda.
            async with self._connection.channel() as channel:
                fila = await channel.declare_queue(nome, passive=True)
                morta = None
                try:
                    morta = await channel.declare_queue(
                        self.settings.run_dead_letter_queue, passive=True
                    )
                except Exception:  # noqa: BLE001 - fila morta ausente não é falha
                    morta = None
                return QueueSnapshot(
                    reachable=True,
                    queue=nome,
                    messages_ready=fila.declaration_result.message_count,
                    consumers=fila.declaration_result.consumer_count,
                    dead_letter_queue=self.settings.run_dead_letter_queue,
                    dead_letter_ready=(
                        morta.declaration_result.message_count if morta is not None else None
                    ),
                    checked_at=time.monotonic(),
                )
        except Exception as erro:  # noqa: BLE001 - a sonda nunca deve levantar
            return QueueSnapshot(
                reachable=False,
                queue=nome,
                checked_at=time.monotonic(),
                error=f"{type(erro).__name__}: {erro}",
            )

    async def publish_run(self, command: RunPipelineCommand) -> None:
        channel, _ = await self._declare()
        try:
            await channel.default_exchange.publish(
                Message(
                    command.model_dump_json().encode("utf-8"),
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                    message_id=str(command.pipeline_run_id),
                ),
                routing_key=self.settings.run_command_queue,
                mandatory=True,
            )
        finally:
            await channel.close()

    async def consume_runs(self, handler: CommandHandler) -> None:
        channel, queue = await self._declare()
        logger.info("worker_listening", extra={"queue": queue.name})

        async with queue.iterator() as iterator:
            async for message in iterator:
                try:
                    command = RunPipelineCommand.model_validate_json(message.body)
                    await handler(command)
                except Exception:
                    logger.exception("run_command_failed", extra={"message_id": message.message_id})
                    await message.reject(requeue=False)
                else:
                    await message.ack()

        await channel.close()
