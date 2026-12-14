"""Спільний каркас мікросервісу: БД, брокер, outbox relay, фонові задачі, /health, X-Instance."""
import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from typing import Awaitable, Callable, Sequence

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import config, db, messaging, outbox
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
    # Формат логів з ім'ям сервісу та репліки
    logging.basicConfig(level=logging.INFO,
                        format=f"%(asctime)s {config.SERVICE_NAME}@{config.INSTANCE_ID} %(name)s: %(message)s")

    # Життєвий цикл
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await db.connect(schema_sql + outbox.SCHEMA + messaging.SCHEMA)  # схема сервісу + спільні таблиці
        await broker.connect()
        if on_startup:
            await on_startup()  # підписки сервісу на події
        tasks = [asyncio.create_task(outbox.relay())] + [asyncio.create_task(job()) for job in background]
        yield
        for task in tasks:
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.gather(*tasks)
        await broker.connection.close()
        await db.pool.close()

    app = FastAPI(title=title, lifespan=lifespan)

    # Заголовок відповіді з ім'ям репліки
    @app.middleware("http")
    async def add_instance_header(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Instance"] = f"{config.SERVICE_NAME}@{config.INSTANCE_ID}"
        return response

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

    return app
