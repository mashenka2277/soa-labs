"""shipment-service — контекст «Відправлення і відстеження» (core)."""
import random

from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field

from common import config, db, outbox
from common.app import create_app, periodic
from common.auth import require_scopes
from common.http import get_json
from common.messaging import broker

from . import saga

# Схема бази: відправлення та їхні скани
SCHEMA = """--sql
CREATE TABLE IF NOT EXISTS shipments (
    ttn         TEXT PRIMARY KEY,
    sender      TEXT NOT NULL,
    recipient   TEXT NOT NULL,
    phone       TEXT NOT NULL,
    weight_kg   NUMERIC(8, 2) NOT NULL CHECK (weight_kg > 0),
    from_branch TEXT NOT NULL,
    to_branch   TEXT NOT NULL,
    route       JSONB NOT NULL,
    status      TEXT NOT NULL,
    price       NUMERIC(10, 2),
    paid        BOOLEAN NOT NULL DEFAULT false,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS scans (
    id         BIGSERIAL PRIMARY KEY,
    ttn        TEXT NOT NULL REFERENCES shipments (ttn),
    point      TEXT NOT NULL,
    status     TEXT NOT NULL,
    scanned_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


# Моделі запитів

class ShipmentIn(BaseModel):
    """Дані нового відправлення."""
    sender: str
    recipient: str
    phone: str
    weight_kg: float = Field(gt=0)
    from_branch: str = Field(examples=["Kyiv-1"])
    to_branch: str = Field(examples=["Lviv-3"])


class ScanIn(BaseModel):
    """Точка сканування."""
    point: str = Field(examples=["SC Kyiv"])


class RedirectIn(BaseModel):
    """Нове відділення призначення."""
    to_branch: str


# Доменна логіка

def city(branch: str) -> str:
    """Місто відділення: «Kyiv-1» → «Kyiv»."""
    return branch.split("-")[0].strip()


def build_route(from_branch: str, to_branch: str) -> list[str]:
    """Маршрут: відділення відправлення → сортувальний центр(и) → відділення призначення."""
    route = [from_branch, f"SC {city(from_branch)}"]
    if city(from_branch) != city(to_branch):
        route.append(f"SC {city(to_branch)}")
    route.append(to_branch)
    return route


async def get_shipment(conn, ttn: str, for_update: bool = False):
    """Відправлення за ТТН або 404; for_update — блокування рядка від паралельних змін."""
    lock = " FOR UPDATE" if for_update else ""
    shipment = await conn.fetchrow(f"SELECT * FROM shipments WHERE ttn = $1{lock}", ttn)
    if shipment is None:
        raise HTTPException(404, "Shipment not found")
    return shipment


def ensure_not_lost(shipment) -> None:
    """Заборона змін під час SAGA загублення."""
    if shipment["status"] == "LOSS_PENDING":
        raise HTTPException(409, "Shipment is under loss investigation")
    if shipment["status"] == "LOST":
        raise HTTPException(409, "Shipment is marked as lost")


# Обробка подій (хореографія)

async def on_event(conn, event: dict) -> None:
    """Оплата відправлення, виплата компенсації."""
    data = event["data"]
    if event["type"] == "payment.received":
        await conn.execute("UPDATE shipments SET paid = true, price = $2 WHERE ttn = $1",
                           data["ttn"], data["amount"])
    elif event["type"] == "compensation.paid":
        await saga.complete(conn, data["saga_id"], data["ttn"])


async def startup() -> None:
    """Підписка на події billing-service і його DLQ."""
    await broker.subscribe("shipment.q", ["payment.received", "compensation.paid"], on_event)
    await broker.watch_dead_letters("shipment.billing-dlq.q", "billing.q", saga.on_billing_dead_letter)


app = create_app("shipment-service", SCHEMA + saga.SCHEMA, startup, background=[
    periodic(saga.detect_lost, 10),  # крок 1 SAGA
    periodic(saga.expire, 5),        # відкат по таймауту
])


# REST API

@app.post("/api/shipments", status_code=201, dependencies=[Depends(require_scopes("shipments.write"))])
async def register(body: ShipmentIn):
    """Реєстрація посилки працівником відділення: ТТН, маршрут, вартість."""
    ttn = "59" + "".join(random.choices("0123456789", k=12))  # 14-значний номер ТТН
    route = build_route(body.from_branch, body.to_branch)

    # Синхронний виклик billing-service через gateway
    try:
        quote = await get_json("/api/billing/quote", {
            "weight_kg": body.weight_kg,
            "from_city": city(body.from_branch),
            "to_city": city(body.to_branch),
        })
        price = quote["price"]
    except Exception:
        price = None  # billing недоступний: вартість порахує billing-service за подією

    # Відправлення, перший скан і подія в outbox — одна транзакція
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO shipments (ttn, sender, recipient, phone, weight_kg, from_branch, to_branch, "
                "route, status, price) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'REGISTERED', $9)",
                ttn, body.sender, body.recipient, body.phone, body.weight_kg,
                body.from_branch, body.to_branch, route, price)
            await conn.execute("INSERT INTO scans (ttn, point, status) VALUES ($1, $2, 'REGISTERED')",
                               ttn, body.from_branch)
            # Асинхронна подія для billing-service і notification-service
            await outbox.add(conn, "shipment.registered", {
                "ttn": ttn, "phone": body.phone, "weight_kg": body.weight_kg,
                "from_city": city(body.from_branch), "to_city": city(body.to_branch), "price": price,
            })
    return {"ttn": ttn, "route": route, "price": price, "status": "REGISTERED"}


@app.post("/api/shipments/{ttn}/scans", status_code=201, dependencies=[Depends(require_scopes("tracking.write"))])
async def scan(ttn: str, body: ScanIn):
    """Скан посилки в точці маршруту."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            shipment = await get_shipment(conn, ttn, for_update=True)
            ensure_not_lost(shipment)
            if shipment["status"] in ("ARRIVED", "DELIVERED"):
                raise HTTPException(409, "Shipment has already arrived at the destination branch")
            if body.point not in shipment["route"]:
                raise HTTPException(422, "Point is not on the shipment route")

            # Захист від дубля: повторний скан у тій самій точці
            last_point = await conn.fetchval(
                "SELECT point FROM scans WHERE ttn = $1 ORDER BY id DESC LIMIT 1", ttn)
            if last_point == body.point:
                raise HTTPException(409, "Shipment has already been scanned at this point")

            # Статус: ARRIVED у відділенні призначення, IN_TRANSIT в інших точках
            status = "ARRIVED" if body.point == shipment["to_branch"] else "IN_TRANSIT"
            await conn.execute("INSERT INTO scans (ttn, point, status) VALUES ($1, $2, $3)", ttn, body.point, status)
            await conn.execute("UPDATE shipments SET status = $2 WHERE ttn = $1", ttn, status)
            event_type = "shipment.arrived" if status == "ARRIVED" else "shipment.scanned"
            await outbox.add(conn, event_type, {"ttn": ttn, "point": body.point, "status": status})
    return {"ttn": ttn, "point": body.point, "status": status}


@app.post("/api/shipments/{ttn}/deliver", dependencies=[Depends(require_scopes("tracking.write"))])
async def deliver(ttn: str):
    """Видача посилки отримувачу у відділенні призначення."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            shipment = await get_shipment(conn, ttn, for_update=True)
            if shipment["status"] != "ARRIVED":
                raise HTTPException(409, "Only an arrived shipment can be delivered")
            await conn.execute("INSERT INTO scans (ttn, point, status) VALUES ($1, $2, 'DELIVERED')",
                               ttn, shipment["to_branch"])
            await conn.execute("UPDATE shipments SET status = 'DELIVERED' WHERE ttn = $1", ttn)
            await outbox.add(conn, "shipment.delivered", {"ttn": ttn, "point": shipment["to_branch"]})
    return {"ttn": ttn, "status": "DELIVERED"}


@app.post("/api/shipments/{ttn}/redirect", dependencies=[Depends(require_scopes("shipments.write"))])
async def redirect(ttn: str, body: RedirectIn):
    """Переадресація: нове відділення призначення і перебудований маршрут."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            shipment = await get_shipment(conn, ttn, for_update=True)
            ensure_not_lost(shipment)
            if shipment["status"] in ("ARRIVED", "DELIVERED"):
                raise HTTPException(409, "Redirection is only possible before arrival")
            route = build_route(shipment["from_branch"], body.to_branch)
            await conn.execute("UPDATE shipments SET to_branch = $2, route = $3 WHERE ttn = $1",
                               ttn, body.to_branch, route)
            await outbox.add(conn, "shipment.redirected", {"ttn": ttn, "to_branch": body.to_branch, "route": route})
    return {"ttn": ttn, "to_branch": body.to_branch, "route": route}


@app.get("/api/shipments/track/{ttn}")
async def track(ttn: str):
    """Публічний трекінг: поточний статус та історія руху."""
    async with db.pool.acquire() as conn:
        shipment = await get_shipment(conn, ttn)
        scans = await conn.fetch("SELECT point, status, scanned_at FROM scans WHERE ttn = $1 ORDER BY id", ttn)
    return {
        "ttn": ttn, "status": shipment["status"], "route": shipment["route"],
        "paid": shipment["paid"], "price": shipment["price"],
        "history": [dict(s) for s in scans],
    }


@app.get("/api/shipments", dependencies=[Depends(require_scopes("shipments.read"))])
async def list_shipments():
    """Останні відправлення (адміністративна частина)."""
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("SELECT ttn, from_branch, to_branch, status, price, paid FROM shipments "
                                "ORDER BY created_at DESC LIMIT 50")
    return [dict(r) for r in rows]


@app.get("/api/shipments/sagas", dependencies=[Depends(require_scopes("ops.admin"))])
async def list_sagas():
    """Журнал SAGA."""
    return await saga.recent()


@app.get("/api/shipments/chain")
async def chain():
    """Ланцюжок синхронних викликів shipment → billing → notification з іменами реплік."""
    rest = await get_json("/api/billing/chain")
    return {"chain": [f"shipment@{config.INSTANCE_ID}"] + rest["chain"]}
