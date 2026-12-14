"""Асинхронна взаємодія через RabbitMQ: доменні події в topic exchange."""
import asyncio
import json
import logging
from datetime import datetime
from typing import Awaitable, Callable

import aio_pika
import asyncpg

from . import config, db

EXCHANGE = "shipping.events"      # спільний topic exchange для всіх доменних подій
DLX = "shipping.dlx"              # exchange для повідомлень, що не вдалося обробити
MAX_ATTEMPTS = 3                  # кількість спроб обробки до переходу в DLQ
RETRY_DELAY = 2                   # пауза між спробами, с

log = logging.getLogger("messaging")

# Журнал оброблених подій: захист від повторної обробки (ідемпотентність)
SCHEMA = """--sql
CREATE TABLE IF NOT EXISTS processed_events (
    message_id   TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

Handler = Callable[[asyncpg.Connection, dict], Awaitable[None]]


class Broker:
    """Підключення до RabbitMQ, публікація подій і підписка на них."""

    def __init__(self) -> None:
        self.connection = None
        self.channel = None
        self.exchange = None
        self.dlx = None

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

        self.channel = await self.connection.channel()  # publisher confirms увімкнені за замовчуванням
        await self.channel.set_qos(prefetch_count=10)  # ліміт непідтверджених повідомлень на консьюмера
        self.exchange = await self.channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
        self.dlx = await self.channel.declare_exchange(DLX, aio_pika.ExchangeType.DIRECT, durable=True)

    @property
    def is_connected(self) -> bool:
        """Стан з'єднання для health check."""
        return bool(self.connection) and not self.connection.is_closed

    async def publish(self, message_id: str, event_type: str, data: dict, occurred_at: datetime) -> None:
        """Публікація події; routing key = тип події, напр. shipment.registered."""
        # Конверт події
        event = {
            "message_id": message_id,
            "type": event_type,
            "source": config.SERVICE_NAME,
            "occurred_at": occurred_at.isoformat(),
            "data": data,
        }
        # Persistent-повідомлення: збереження на диску при перезапуску брокера
        message = aio_pika.Message(
            body=json.dumps(event, default=str).encode(),
            content_type="application/json",
            message_id=message_id,
            type=event_type,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self.exchange.publish(message, routing_key=event_type)
        log.info("published %s %s", event_type, data)

    async def subscribe(self, queue_name: str, routing_keys: list[str], handler: Handler) -> None:
        """Власна черга сервісу, прив'язана до потрібних типів подій, і своя DLQ."""
        # DLQ: повідомлення після вичерпання спроб
        dlq = await self.channel.declare_queue(f"{queue_name}.dlq", durable=True)
        await dlq.bind(self.dlx, routing_key=queue_name)

        # Durable-черга: події чекають, поки сервіс недоступний
        queue = await self.channel.declare_queue(queue_name, durable=True, arguments={
            "x-dead-letter-exchange": DLX,
            "x-dead-letter-routing-key": queue_name,
        })
        for key in routing_keys:
            await queue.bind(self.exchange, routing_key=key)

        # Обробник повідомлень: ідемпотентна обробка, повтори, DLQ
        async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            attempt = int((message.headers or {}).get("x-attempt", 1))
            try:
                event = json.loads(message.body)
                log.info("received %s %s (attempt %d)", event["type"], event["data"], attempt)
                await self._handle_once(event, handler)
                await message.ack()
            except Exception as exc:
                if attempt < MAX_ATTEMPTS:
                    log.warning("processing failed (attempt %d/%d): %r, retrying", attempt, MAX_ATTEMPTS, exc)
                    await asyncio.sleep(RETRY_DELAY)
                    await self._requeue(message, queue_name, attempt + 1)
                    await message.ack()
                else:
                    log.error("processing failed (attempt %d/%d): %r, moved to %s.dlq",
                              attempt, MAX_ATTEMPTS, exc, queue_name)
                    await message.reject(requeue=False)  # dead-lettering у DLQ

        await queue.consume(on_message)

    @staticmethod
    async def _handle_once(event: dict, handler: Handler) -> None:
        """Обробка події та запис у журнал оброблених в одній транзакції."""
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                is_new = await conn.fetchval(
                    "INSERT INTO processed_events (message_id) VALUES ($1) "
                    "ON CONFLICT DO NOTHING RETURNING true", event["message_id"])
                if not is_new:
                    log.info("duplicate %s skipped", event["message_id"])
                    return
                await handler(conn, event)

    async def _requeue(self, message: aio_pika.abc.AbstractIncomingMessage, queue_name: str, attempt: int) -> None:
        """Повторна постановка в чергу сервісу з лічильником спроб."""
        retry = aio_pika.Message(
            body=message.body,
            content_type=message.content_type,
            message_id=message.message_id,
            type=message.type,
            headers={"x-attempt": attempt},
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self.channel.default_exchange.publish(retry, routing_key=queue_name)


broker = Broker()  # один клієнт брокера на процес
