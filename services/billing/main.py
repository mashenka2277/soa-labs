"""billing-service — контекст «Оплата» (supporting)."""
import logging
from datetime import datetime, timezone

from fastapi import Depends, HTTPException

from common import config, db, outbox
from common.app import create_app
from common.auth import require_scopes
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
CREATE TABLE IF NOT EXISTS compensations (
    ttn        TEXT PRIMARY KEY,
    saga_id    BIGINT NOT NULL,
    amount     NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

log = logging.getLogger("saga")

fail_compensation = False  # імітація збою платіжного провайдера


# Доменна логіка

def calc_price(weight_kg: float, from_city: str, to_city: str) -> float:
    """Тариф: 50 грн + 20 грн/кг, між різними містами ×1,2."""
    price = 50 + 20 * weight_kg
    if from_city != to_city:
        price *= 1.2
    return round(price, 2)


# Обробка подій (хореографія)

async def on_event(conn, event: dict) -> None:
    """Платіж за нову посилку, компенсація за загублену."""
    data = event["data"]
    if event["type"] == "shipment.lost":
        await pay_compensation(conn, data)
    elif event["type"] == "shipment.registered":
        # Ціна із синхронного запиту або власний розрахунок, якщо його не було
        amount = data["price"] or calc_price(data["weight_kg"], data["from_city"], data["to_city"])
        await conn.execute("INSERT INTO payments (ttn, amount, status) VALUES ($1, $2, 'PENDING') "
                           "ON CONFLICT (ttn) DO NOTHING", data["ttn"], amount)


async def pay_compensation(conn, data: dict) -> None:
    """Крок 2 SAGA: виплата компенсації."""
    # SAGA вже відкочена по таймауту
    if datetime.now(timezone.utc) > datetime.fromisoformat(data["expires_at"]):
        log.warning("saga %s for %s expired, skipped", data["saga_id"], data["ttn"])
        return
    if fail_compensation:
        raise RuntimeError("Payment provider unavailable")
    amount = await conn.fetchval("SELECT amount FROM payments WHERE ttn = $1 AND status = 'PAID'", data["ttn"])
    if amount is None:
        raise RuntimeError("No payment for shipment")
    inserted = await conn.fetchval("INSERT INTO compensations (ttn, saga_id, amount) VALUES ($1, $2, $3) "
                                   "ON CONFLICT (ttn) DO NOTHING RETURNING true", data["ttn"], data["saga_id"], amount)
    if inserted:
        await outbox.add(conn, "compensation.paid",
                         {"ttn": data["ttn"], "saga_id": data["saga_id"], "amount": float(amount)})
        log.info("compensation %.2f UAH for %s paid", amount, data["ttn"])


async def startup() -> None:
    """Підписка на події shipment-service."""
    await broker.subscribe("billing.q", ["shipment.registered", "shipment.lost"], on_event)


app = create_app("billing-service", SCHEMA, startup)


# REST API

@app.get("/api/billing/quote")
async def quote(weight_kg: float, from_city: str, to_city: str):
    """Розрахунок вартості: синхронний виклик від shipment-service."""
    return {"price": calc_price(weight_kg, from_city, to_city), "instance": config.INSTANCE_ID}


@app.post("/api/billing/payments/{ttn}/pay", dependencies=[Depends(require_scopes("billing.write"))])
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


@app.get("/api/billing/payments", dependencies=[Depends(require_scopes("billing.read"))])
async def list_payments():
    """Останні платежі."""
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("SELECT ttn, amount, status, paid_at FROM payments ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]


@app.get("/api/billing/compensations", dependencies=[Depends(require_scopes("billing.read"))])
async def list_compensations():
    """Виплачені компенсації."""
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("SELECT ttn, saga_id, amount, created_at FROM compensations "
                                "ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]


@app.post("/api/billing/admin/fail-compensation", dependencies=[Depends(require_scopes("ops.admin"))])
async def set_compensation_failure(enabled: bool):
    """Перемикач імітації збою."""
    global fail_compensation
    fail_compensation = enabled
    log.warning("compensation failure simulation %s", "enabled" if enabled else "disabled")
    return {"fail_compensation": enabled, "instance": config.INSTANCE_ID}


@app.get("/api/billing/chain")
async def chain():
    """Наступна ланка синхронного ланцюжка: notification-service."""
    rest = await get_json("/api/notifications/chain")
    return {"chain": [f"billing@{config.INSTANCE_ID}"] + rest["chain"]}
