"""Transactional outbox: подія зберігається в тій самій транзакції, що й зміна стану."""
import asyncio
import logging
import uuid

import asyncpg
from opentelemetry.trace import SpanKind

from . import db
from .messaging import broker
from .observability import extract, inject, tracer

log = logging.getLogger("outbox")

# Таблиця outbox: події, що чекають на публікацію в брокер
SCHEMA = """--sql
CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID NOT NULL UNIQUE,
    type         TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (id) WHERE published_at IS NULL;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS trace_context JSONB;
"""


async def add(conn: asyncpg.Connection, event_type: str, data: dict) -> None:
    """Запис події в outbox у поточній транзакції разом з контекстом трасування."""
    await conn.execute("INSERT INTO outbox (message_id, type, payload, trace_context) VALUES ($1, $2, $3, $4)",
                       uuid.uuid4(), event_type, data, inject())


async def relay(interval: float = 0.5) -> None:
    """Фонова пересилка подій з outbox у RabbitMQ (outbox relay)."""
    while True:
        try:
            sent = await _publish_batch()
        except Exception as exc:
            log.warning("outbox relay paused: %s", type(exc).__name__)
            sent = 0
            await asyncio.sleep(2)  # пауза при недоступності брокера чи БД
        if not sent:
            await asyncio.sleep(interval)


async def _publish_batch(limit: int = 100) -> int:
    """Пачка неопублікованих подій; SKIP LOCKED — без конфліктів між репліками."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                "SELECT id, message_id, type, payload, created_at, trace_context FROM outbox "
                "WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED", limit)
            for row in rows:
                # Спан публікації: продовження трасу запиту-джерела
                with tracer.start_as_current_span(
                        f"publish {row['type']}", context=extract(row["trace_context"]), kind=SpanKind.PRODUCER,
                        attributes={"messaging.system": "rabbitmq", "messaging.destination.name": row["type"],
                                    "messaging.message.id": str(row["message_id"])}):
                    # At-least-once: можливий повтор, консьюмери відкидають дублікати за message_id
                    await asyncio.wait_for(  # таймаут публікації
                        broker.publish(str(row["message_id"]), row["type"], row["payload"], row["created_at"],
                                       headers=inject()),
                        timeout=5)
                await conn.execute("UPDATE outbox SET published_at = now() WHERE id = $1", row["id"])
    return len(rows)
