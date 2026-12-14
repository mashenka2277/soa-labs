"""SAGA «Посилку загублено → компенсація»: ініціатор і координатор відкату."""
import logging
import os

from common import db, outbox

LOST_AFTER_SECONDS = float(os.getenv("LOST_AFTER_SECONDS", "259200"))  # 72 год без сканів
SAGA_TIMEOUT_SECONDS = float(os.getenv("SAGA_TIMEOUT_SECONDS", "3600"))  # таймаут відповіді billing

log = logging.getLogger("saga")

# Журнал SAGA: одна активна SAGA на посилку
SCHEMA = """--sql
CREATE TABLE IF NOT EXISTS sagas (
    id          BIGSERIAL PRIMARY KEY,
    ttn         TEXT NOT NULL REFERENCES shipments (ttn),
    type        TEXT NOT NULL,
    status      TEXT NOT NULL,
    prev_status TEXT NOT NULL,
    reason      TEXT,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS sagas_one_active ON sagas (ttn) WHERE status = 'STARTED';
"""

# Посилки в дорозі без сканів довше за поріг і без SAGA після останнього скану
_LAST_MOVE = ("(SELECT max(c.scanned_at) FROM scans c "
              "WHERE c.ttn = s.ttn AND c.status IN ('REGISTERED', 'IN_TRANSIT'))")
DETECT_SQL = f"""--sql
SELECT s.ttn, s.status FROM shipments s
WHERE s.status = 'IN_TRANSIT'
  AND {_LAST_MOVE} < now() - make_interval(secs => $1)
  AND NOT EXISTS (SELECT 1 FROM sagas g WHERE g.ttn = s.ttn AND g.started_at > {_LAST_MOVE})
ORDER BY s.created_at
LIMIT 20
FOR UPDATE SKIP LOCKED
"""


async def _last_point(conn, ttn: str) -> str:
    """Точка останнього скану."""
    return await conn.fetchval("SELECT point FROM scans WHERE ttn = $1 ORDER BY id DESC LIMIT 1", ttn)


async def _set_status(conn, ttn: str, status: str, history_status: str | None = None) -> None:
    """Статус відправлення і запис в історії руху."""
    await conn.execute("UPDATE shipments SET status = $2 WHERE ttn = $1", ttn, status)
    await conn.execute("INSERT INTO scans (ttn, point, status) VALUES ($1, $2, $3)",
                       ttn, await _last_point(conn, ttn), history_status or status)


# Крок 1: запуск SAGA

async def detect_lost() -> None:
    """Пошук загублених посилок (фонова задача)."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            for row in await conn.fetch(DETECT_SQL, LOST_AFTER_SECONDS):  # SKIP LOCKED: без дублів між репліками
                await _start(conn, row["ttn"], row["status"])


async def _start(conn, ttn: str, prev_status: str) -> None:
    """Статус LOSS_PENDING, запис SAGA, подія shipment.lost — одна транзакція."""
    expires_at = await conn.fetchval("SELECT now() + make_interval(secs => $1)", SAGA_TIMEOUT_SECONDS)
    await _set_status(conn, ttn, "LOSS_PENDING")
    saga_id = await conn.fetchval(
        "INSERT INTO sagas (ttn, type, status, prev_status, expires_at) "
        "VALUES ($1, 'loss_compensation', 'STARTED', $2, $3) RETURNING id", ttn, prev_status, expires_at)
    await outbox.add(conn, "shipment.lost", {"ttn": ttn, "saga_id": saga_id, "expires_at": expires_at.isoformat()})
    log.info("saga %d started: shipment %s is considered lost", saga_id, ttn)


# Крок 3: завершення SAGA

async def complete(conn, saga_id: int, ttn: str) -> None:
    """Статус LOST, SAGA COMPLETED."""
    saga = await conn.fetchrow("SELECT status FROM sagas WHERE id = $1 FOR UPDATE", saga_id)
    if saga is None or saga["status"] != "STARTED":
        log.warning("saga %d for %s is not active, compensation.paid ignored", saga_id, ttn)
        return
    await _set_status(conn, ttn, "LOST")
    await conn.execute("UPDATE sagas SET status = 'COMPLETED', finished_at = now() WHERE id = $1", saga_id)
    log.info("saga %d completed: shipment %s is lost, compensation paid", saga_id, ttn)


# Компенсуюча транзакція

async def rollback(conn, saga_id: int, reason: str) -> None:
    """Попередній статус, SAGA ROLLED_BACK, подія shipment.loss_cancelled (ідемпотентно)."""
    saga = await conn.fetchrow("SELECT ttn, status, prev_status FROM sagas WHERE id = $1 FOR UPDATE", saga_id)
    if saga is None or saga["status"] != "STARTED":
        return
    ttn = saga["ttn"]
    await _set_status(conn, ttn, saga["prev_status"], history_status="LOSS_CANCELLED")
    await conn.execute("UPDATE sagas SET status = 'ROLLED_BACK', reason = $2, finished_at = now() WHERE id = $1",
                       saga_id, reason)
    await outbox.add(conn, "shipment.loss_cancelled", {"ttn": ttn, "saga_id": saga_id, "reason": reason})
    log.warning("saga %d rolled back (%s): shipment %s is back to %s", saga_id, reason, ttn, saga["prev_status"])


async def on_billing_dead_letter(conn, event: dict) -> None:
    """Відкат по DLQ billing."""
    if event.get("type") == "shipment.lost":
        await rollback(conn, event["data"]["saga_id"], "dlq")


async def expire() -> None:
    """Відкат по таймауту (фонова задача)."""
    async with db.pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch("SELECT id FROM sagas WHERE status = 'STARTED' AND expires_at < now() "
                                    "ORDER BY id LIMIT 20 FOR UPDATE SKIP LOCKED")
            for row in rows:
                await rollback(conn, row["id"], "timeout")


async def recent(limit: int = 20) -> list[dict]:
    """Останні SAGA."""
    async with db.pool.acquire() as conn:
        rows = await conn.fetch("SELECT id, ttn, status, reason, prev_status, started_at, expires_at, finished_at "
                                "FROM sagas ORDER BY id DESC LIMIT $1", limit)
    return [dict(r) for r in rows]
