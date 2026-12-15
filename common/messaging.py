"""Асинхронна взаємодія через RabbitMQ: доменні події в topic exchange."""
import asyncio
import json
import logging
from datetime import datetime
from typing import Awaitable, Callable

import aio_pika
import asyncpg
from opentelemetry.trace import SpanKind, Status, StatusCode

from . import config, db
from .observability import extract, inject, tracer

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
        """Стан з'єднання для health check і метрик."""
        return bool(self.connection) and not self.connection.is_closed and self.connection.connected.is_set()

    async def publish(self, message_id: str, event_type: str, data: dict, occurred_at: datetime,
                      headers: dict | None = None) -> None:
        """Публікація події; routing key = тип події, напр. shipment.registered."""
        # Конверт події
        event = {
            "message_id": message_id,
            "type": event_type,
            "source": config.SERVICE_NAME,
            "occurred_at": occurred_at.isoformat(),
            "data": data,
        }
        # Persistent-повідомлення: збереження на диску при перезапуску брокера; traceparent у заголовках
        message = aio_pika.Message(
            body=json.dumps(event, default=str).encode(),
            content_type="application/json",
            message_id=message_id,
            type=event_type,
            headers=headers or {},
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self.exchange.publish(message, routing_key=event_type)
        log.info("published %s %s", event_type, data, extra=_fields(event))

    async def subscribe(self, queue_name: str, routing_keys: list[str], handler: Handler) -> None:
        """Власна черга сервісу, прив'язана до потрібних типів подій."""
        queue = await self._declare(queue_name)
        for key in routing_keys:
            await queue.bind(self.exchange, routing_key=key)
        await self._consume(queue, queue_name, handler)

    async def watch_dead_letters(self, queue_name: str, source_queue: str, handler: Handler) -> None:
        """Черга-спостерігач за DLQ іншого сервісу (копія повідомлень, DLQ не спорожнюється)."""
        queue = await self._declare(queue_name)
        await queue.bind(self.dlx, routing_key=source_queue)
        await self._consume(queue, queue_name, handler)

    async def _declare(self, queue_name: str) -> aio_pika.abc.AbstractQueue:
        """Durable-черга з власною DLQ."""
        # DLQ: повідомлення після вичерпання спроб
        dlq = await self.channel.declare_queue(f"{queue_name}.dlq", durable=True)
        await dlq.bind(self.dlx, routing_key=queue_name)

        # Durable-черга: події чекають, поки сервіс недоступний
        return await self.channel.declare_queue(queue_name, durable=True, arguments={
            "x-dead-letter-exchange": DLX,
            "x-dead-letter-routing-key": queue_name,
        })

    async def _consume(self, queue: aio_pika.abc.AbstractQueue, queue_name: str, handler: Handler) -> None:
        """Запуск консьюмера черги."""
        # Обробник повідомлень: спан обробки, ідемпотентна обробка, повтори, DLQ
        async def on_message(message: aio_pika.abc.AbstractIncomingMessage) -> None:
            attempt = self._attempt(message, queue_name)
            with tracer.start_as_current_span(
                    f"process {message.type or 'message'}", context=extract(message.headers), kind=SpanKind.CONSUMER,
                    attributes={"messaging.system": "rabbitmq", "messaging.destination.name": queue_name,
                                "messaging.message.id": message.message_id or "", "retry.attempt": attempt}) as span:
                fields = {"message_id": message.message_id, "event_type": message.type, "queue": queue_name}
                try:
                    event = json.loads(message.body)
                    fields = _fields(event) | {"queue": queue_name}
                    log.info("received %s %s (attempt %d)", event["type"], event["data"], attempt, extra=fields)
                    await self._handle_once(event, handler)
                    await message.ack()
                except Exception as exc:
                    span.record_exception(exc)
                    span.set_status(Status(StatusCode.ERROR, repr(exc)))
                    if attempt < MAX_ATTEMPTS:
                        log.warning("processing failed (attempt %d/%d): %r, retrying",
                                    attempt, MAX_ATTEMPTS, exc, extra=fields)
                        await asyncio.sleep(RETRY_DELAY)
                        await self._requeue(message, queue_name, attempt + 1)
                        await message.ack()
                    else:
                        log.error("processing failed (attempt %d/%d): %r, moved to %s.dlq",
                                  attempt, MAX_ATTEMPTS, exc, queue_name, extra=fields)
                        await message.reject(requeue=False)  # dead-lettering у DLQ

        await queue.consume(on_message)

    @staticmethod
    def _attempt(message: aio_pika.abc.AbstractIncomingMessage, queue_name: str) -> int:
        """Номер спроби в межах цієї черги."""
        headers = message.headers or {}
        source = headers.get("x-queue")
        if isinstance(source, bytes):
            source = source.decode()
        return int(headers.get("x-attempt", 1)) if source == queue_name else 1

    @staticmethod
    async def _handle_once(event: dict, handler: Handler) -> None:
        """Обробка події та запис у журнал оброблених в одній транзакції."""
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                is_new = await conn.fetchval(
                    "INSERT INTO processed_events (message_id) VALUES ($1) "
                    "ON CONFLICT DO NOTHING RETURNING true", event["message_id"])
                if not is_new:
                    log.info("duplicate %s skipped", event["message_id"], extra=_fields(event))
                    return
                await handler(conn, event)

    async def _requeue(self, message: aio_pika.abc.AbstractIncomingMessage, queue_name: str, attempt: int) -> None:
        """Повторна постановка в чергу сервісу з лічильником спроб."""
        retry = aio_pika.Message(
            body=message.body,
            content_type=message.content_type,
            message_id=message.message_id,
            type=message.type,
            headers={"x-attempt": attempt, "x-queue": queue_name, **inject()},  # повтор у тому самому трасі
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await self.channel.default_exchange.publish(retry, routing_key=queue_name)


def _fields(event: dict) -> dict:
    """Бізнес-поля події для JSON-логу."""
    data = event.get("data") or {}
    return {"event_type": event.get("type"), "message_id": event.get("message_id"), "ttn": data.get("ttn")}


broker = Broker()  # один клієнт брокера на процес
