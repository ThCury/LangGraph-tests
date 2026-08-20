import logging
from collections.abc import Awaitable, Callable

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractRobustConnection

from app.application.commands import RunPipelineCommand
from app.core.settings import Settings

logger = logging.getLogger(__name__)
CommandHandler = Callable[[RunPipelineCommand], Awaitable[None]]


class RabbitMQBroker:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._connection: AbstractRobustConnection | None = None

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
