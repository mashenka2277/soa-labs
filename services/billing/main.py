"""billing-service — контекст «Оплата» (supporting)."""
from fastapi import HTTPException

from common import config, db, outbox
from common.app import create_app
from common.http import get_json
from common.messaging import broker

# Схема бази: платежі за відправлення
SCHEMA = """--sql
CREATE TABLE IF NOT EXISTS payments (
    ttn        TEXT PRIMARY KEY,
    amount     NUMERIC(10, 2) NOT NULL CHECK (amount > 0),
    status     TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    paid_at    TIMESTAMPTZ
);
"""


# Доменна логіка

def calc_price(weight_kg: float, from_city: str, to_city: str) -> float:
    """Тариф: 50 грн + 20 грн/кг, між різними містами ×1,2."""
    price = 50 + 20 * weight_kg
    if from_city != to_city:
        price *= 1.2
    return round(price, 2)


# Обробка подій (хореографія)

async def on_event(conn, event: dict) -> None:
    """Створення платежу на подію реєстрації посилки."""
    if event["type"] == "shipment.registered":
        data = event["data"]
        # Ціна із синхронного запиту або власний розрахунок, якщо його не було
        amount = data["price"] or calc_price(data["weight_kg"], data["from_city"], data["to_city"])
        await conn.execute("INSERT INTO payments (ttn, amount, status) VALUES ($1, $2, 'PENDING') "
                           "ON CONFLICT (ttn) DO NOTHING", data["ttn"], amount)


async def startup() -> None:
    """Підписка на події shipment-service."""
    await broker.subscribe("billing.q", ["shipment.registered"], on_event)


app = create_app("billing-service", SCHEMA, startup)


# REST API

@app.get("/api/billing/quote")
async def quote(weight_kg: float, from_city: str, to_city: str):
    """Розрахунок вартості: синхронний виклик від shipment-service."""
    return {"price": calc_price(weight_kg, from_city, to_city), "instance": config.INSTANCE_ID}


@app.post("/api/billing/payments/{ttn}/pay")
async def pay(ttn: str):
    """Оплата відправлення клієнтом (імітація платіжного провайдера)."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            payment = await conn.fetchrow("SELECT * FROM payments WHERE ttn = $1 FOR UPDATE", ttn)
            if payment is None:
                raise HTTPException(404, "Payment not found")
            if payment["status"] == "PAID":
                raise HTTPException(409, "Shipment is already paid")
            await conn.execute("UPDATE payments SET status = 'PAID', paid_at = now() WHERE ttn = $1", ttn)
            await outbox.add(conn, "payment.received", {"ttn": ttn, "amount": float(payment["amount"])})
    return {"ttn": ttn, "amount": float(payment["amount"]), "status": "PAID"}


@app.get("/api/billing/payments")
async def list_payments():
    """Останні платежі."""
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("SELECT ttn, amount, status, paid_at FROM payments ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]


@app.get("/api/billing/chain")
async def chain():
    """Наступна ланка синхронного ланцюжка: notification-service."""
    rest = await get_json("/api/notifications/chain")
    return {"chain": [f"billing@{config.INSTANCE_ID}"] + rest["chain"]}
