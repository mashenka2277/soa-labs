"""Асинхронна взаємодія через RabbitMQ: доменні події в topic exchange."""
import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Awaitable, Callable

import aio_pika
import asyncpg

from . import config, db

EXCHANGE = "shipping.events"  # спільний topic exchange для всіх доменних подій
log = logging.getLogger("messaging")

Handler = Callable[[asyncpg.Connection, dict], Awaitable[None]]


class Broker:
    """Підключення до RabbitMQ, публікація подій і підписка на них."""

    def __init__(self) -> None:
        self.connection = None
        self.channel = None
        self.exchange = None

    async def connect(self) -> None:
        """Підключення до брокера й оголошення exchange."""
        # Повторні спроби підключення, поки RabbitMQ стартує
        for _ in range(60):
            try:
                self.connection = await aio_pika.connect_robust(config.RABBITMQ_URL)
                break
            except Exception:
                await asyncio.sleep(2)
        else:
            raise RuntimeError("RabbitMQ is unavailable")

        self.channel = await self.connection.channel()
        await self.channel.set_qos(prefetch_count=10)  # ліміт непідтверджених повідомлень на консьюмера
        self.exchange = await self.channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)

    @property
    def is_connected(self) -> bool:
        """Стан з'єднання для health check."""
        return bool(self.connection) and not self.connection.is_closed

    async def publish(self, event_type: str, data: dict) -> None:
        """Публікація події; routing key = тип події, напр. shipment.registered."""
        # Конверт події
        event = {
            "message_id": str(uuid.uuid4()),
            "type": event_type,
            "source": config.SERVICE_NAME,
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "data": data,
        }
        # Persistent-повідомлення: збереження на диску при перезапуску брокера
        message = aio_pika.Message(
            body=json.dumps(event, default=str).encode(),
            content_type="application/json",
            message_id=event["message_id"],
            type=event_type,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self.exchange.publish(message, routing_key=event_type)
        log.info("published %s %s", event_type, data)

    async def subscribe(self, queue_name: str, routing_keys: list[str], handler: Handler) -> None:
        """Власна черга сервісу, прив'язана до потрібних типів подій."""
        # Durable-черга: події чекають, поки сервіс недоступний
        queue = await self.channel.declare_queue(queue_name, durable=True)
        for key in routing_keys:
            await queue.bind(self.exchange, routing_key=key)

        # Обробник повідомлень: ack після успішної обробки, reject без повтору при помилці
        async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            async with message.process(requeue=False):
                event = json.loads(message.body)
                log.info("received %s %s", event["type"], event["data"])
                async with db.pool.acquire() as conn:
                    async with conn.transaction():
                        await handler(conn, event)

        await queue.consume(on_message)


broker = Broker()  # один клієнт брокера на процес
