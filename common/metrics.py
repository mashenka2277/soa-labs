"""Метрики Prometheus: HTTP-запити, outbox, стан залежностей."""
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from . import config, db
from .messaging import broker

# Дрібні бакети для точного p50/p95/p99, с
BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5,
           0.6, 0.75, 0.9, 1.0, 1.25, 1.5, 2.0, 3.0, 5.0, 10.0)
LABELS = ["replica", "handler", "method", "status"]

# HTTP: тривалість і кількість запитів
REQUEST_DURATION = Histogram("http_request_duration_seconds", "HTTP request duration in seconds",
                             LABELS, buckets=BUCKETS)
REQUESTS = Counter("http_requests", "HTTP requests", LABELS)

# Outbox: аналог лагу реплікації
OUTBOX_PENDING = Gauge("outbox_pending_messages", "Outbox events not yet published to the broker")
OUTBOX_LAG = Gauge("outbox_lag_seconds", "Age of the oldest unpublished outbox event in seconds")

# Стан залежностей з боку сервісу
DEPENDENCY_UP = Gauge("dependency_up", "Dependency availability seen by the service (1 = up)", ["dependency"])


def observe_request(handler: str, method: str, status: int, seconds: float) -> None:
    """Облік одного HTTP-запиту."""
    labels = (config.INSTANCE_ID, handler, method, str(status))
    REQUEST_DURATION.labels(*labels).observe(seconds)
    REQUESTS.labels(*labels).inc()


async def collect() -> None:
    """Періодичний збір метрик outbox і залежностей."""
    DEPENDENCY_UP.labels("rabbitmq").set(1 if broker.is_connected else 0)
    try:
        async with db.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT count(*) AS pending, "
                "COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0) AS lag "
                "FROM outbox WHERE published_at IS NULL")
    except Exception:
        DEPENDENCY_UP.labels("postgres").set(0)
        raise
    DEPENDENCY_UP.labels("postgres").set(1)
    OUTBOX_PENDING.set(row["pending"])
    OUTBOX_LAG.set(float(row["lag"]))


def metrics_response() -> Response:
    """Відповідь /metrics у текстовому форматі Prometheus."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
