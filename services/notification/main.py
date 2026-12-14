"""notification-service — контекст «Сповіщення» (generic)."""
import logging

from fastapi import Depends

from common import config, db
from common.app import create_app
from common.auth import require_scopes
from common.messaging import broker

# Схема бази: контакти клієнтів і журнал сповіщень
SCHEMA = """--sql
CREATE TABLE IF NOT EXISTS contacts (
    ttn   TEXT PRIMARY KEY,
    phone TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS notifications (
    id         BIGSERIAL PRIMARY KEY,
    ttn        TEXT NOT NULL,
    phone      TEXT,
    text       TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

log = logging.getLogger("sms")

# Шаблони повідомлень: лише ключові статуси, не кожен скан
TEXTS = {
    "shipment.registered": "Shipment {ttn} has been registered",
    "shipment.arrived": "Shipment {ttn} has arrived at branch {point}",
    "shipment.delivered": "Shipment {ttn} has been delivered",
    "shipment.redirected": "Shipment {ttn} has been redirected to branch {to_branch}",
    "payment.received": "Payment of {amount:.2f} UAH for shipment {ttn} has been received",
    "shipment.lost": "Shipment {ttn} is considered lost, compensation is being processed",
    "compensation.paid": "Compensation of {amount:.2f} UAH for shipment {ttn} has been paid",
    "shipment.loss_cancelled": "Search for shipment {ttn} continues",
}


# Обробка подій (хореографія)

async def on_event(conn, event: dict) -> None:
    """Обробка події: контакт клієнта, запис сповіщення, імітація SMS."""
    data = event["data"]
    # Read model «Контакти клієнта» з події реєстрації
    if event["type"] == "shipment.registered":
        await conn.execute("INSERT INTO contacts (ttn, phone) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                           data["ttn"], data["phone"])
    phone = await conn.fetchval("SELECT phone FROM contacts WHERE ttn = $1", data["ttn"])
    text = TEXTS[event["type"]].format(**data)
    await conn.execute("INSERT INTO notifications (ttn, phone, text) VALUES ($1, $2, $3)",
                       data["ttn"], phone, text)
    log.info("SMS to %s: %s", phone, text)  # імітація SMS-шлюзу


async def startup() -> None:
    """Підписка на всі події з шаблоном повідомлення."""
    await broker.subscribe("notification.q", list(TEXTS), on_event)


app = create_app("notification-service", SCHEMA, startup)


# REST API

@app.get("/api/notifications", dependencies=[Depends(require_scopes("ops.admin"))])
async def list_notifications():
    """Останні надіслані сповіщення."""
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("SELECT ttn, phone, text, created_at FROM notifications ORDER BY id DESC LIMIT 50")
    return [dict(r) for r in rows]


@app.get("/api/notifications/chain")
async def chain():
    """Остання ланка синхронного ланцюжка."""
    return {"chain": [f"notification@{config.INSTANCE_ID}"]}
