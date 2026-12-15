"""Спільний каркас мікросервісу: БД, брокер, outbox relay, фонові задачі, /health, /metrics, X-Instance."""
import asyncio
import contextlib
import logging
import time
from contextlib import asynccontextmanager
from typing import Awaitable, Callable, Sequence

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import config, db, messaging, metrics, observability, outbox
from .messaging import broker

Job = Callable[[], Awaitable[None]]


def periodic(job: Job, interval: float) -> Job:
    """Періодична фонова задача."""
    log = logging.getLogger("tasks")

    async def loop() -> None:
        while True:
            try:
                await job()
            except Exception:
                log.exception("%s failed", job.__name__)
            await asyncio.sleep(interval)

    loop.__name__ = job.__name__
    return loop


def create_app(title: str, schema_sql: str,
               on_startup: Job | None = None,
               background: Sequence[Job] = ()) -> FastAPI:
    """FastAPI-застосунок зі спільним життєвим циклом."""
    # JSON-логи і трасування
    observability.setup_logging()
    observability.setup_tracing()
    http_log = logging.getLogger("http")

    # Життєвий цикл
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await db.connect(schema_sql + outbox.SCHEMA + messaging.SCHEMA)  # схема сервісу + спільні таблиці
        await broker.connect()
        if on_startup:
            await on_startup()  # підписки сервісу на події
        jobs = [outbox.relay, periodic(metrics.collect, 5), *background]  # relay, збір метрик, задачі сервісу
        tasks = [asyncio.create_task(job()) for job in jobs]
        yield
        for task in tasks:
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.gather(*tasks)
        await broker.connection.close()
        await db.pool.close()

    app = FastAPI(title=title, lifespan=lifespan)

    # Метрики, журнал запитів, штучна затримка, заголовок X-Instance
    @app.middleware("http")
    async def observe(request: Request, call_next):
        path = request.url.path
        if path in ("/health", "/metrics"):  # службові запити поза метриками й логами
            return await call_next(request)
        start = time.perf_counter()
        status = 500
        try:
            if config.CHAOS_DELAY_MS and path.startswith("/api/"):
                await asyncio.sleep(config.CHAOS_DELAY_MS / 1000)  # керована деградація
            response = await call_next(request)
            status = response.status_code
            response.headers["X-Instance"] = f"{config.SERVICE_NAME}@{config.INSTANCE_ID}"
            return response
        finally:
            elapsed = time.perf_counter() - start
            route = getattr(request.scope.get("route"), "path", "unmatched")  # шаблон маршруту, не сирий шлях
            metrics.observe_request(route, request.method, status, elapsed)
            http_log.info("%s %s %d", request.method, path, status, extra={
                "method": request.method, "path": path, "status": status,
                "duration_ms": round(elapsed * 1000, 1)})

    # CORS для дозволених сайтів (cad.kpi.ua)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=config.CORS_ORIGINS,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type"],
        expose_headers=["X-Instance"],
        allow_credentials=False,  # токен у заголовку, не в cookie
        allow_private_network=True,  # Chrome: публічний сайт → localhost
        max_age=600,
    )

    # Health check: лише БД (без брокера події чекають в outbox)
    @app.get("/health", include_in_schema=False)
    async def health():
        ok = db.pool is not None
        return JSONResponse({"status": "UP" if ok else "DOWN",
                             "broker": "connected" if broker.is_connected else "disconnected",
                             "instance": config.INSTANCE_ID},
                            status_code=200 if ok else 503)

    # Метрики для Prometheus (поза gateway, лише внутрішня мережа)
    @app.get("/metrics", include_in_schema=False)
    async def prometheus_metrics():
        return metrics.metrics_response()

    observability.instrument_app(app)  # спани HTTP-запитів
    return app
