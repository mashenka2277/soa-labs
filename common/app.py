"""Спільний каркас мікросервісу: підключення до БД і брокера, outbox relay, /health, заголовок X-Instance."""
import asyncio
import contextlib
import logging
from contextlib import asynccontextmanager
from typing import Awaitable, Callable

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import config, db, messaging, outbox
from .messaging import broker


def create_app(title: str, schema_sql: str,
               on_startup: Callable[[], Awaitable[None]] | None = None) -> FastAPI:
    """FastAPI-застосунок зі спільним життєвим циклом, middleware і health check."""
    # Формат логів з ім'ям сервісу та репліки
    logging.basicConfig(level=logging.INFO,
                        format=f"%(asctime)s {config.SERVICE_NAME}@{config.INSTANCE_ID} %(name)s: %(message)s")

    # Життєвий цикл: підключення на старті, закриття при зупинці
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await db.connect(schema_sql + outbox.SCHEMA + messaging.SCHEMA)  # схема сервісу + спільні таблиці
        await broker.connect()
        if on_startup:
            await on_startup()  # підписки сервісу на події
        relay_task = asyncio.create_task(outbox.relay())
        yield
        relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await relay_task
        await broker.connection.close()
        await db.pool.close()

    app = FastAPI(title=title, lifespan=lifespan)

    # Заголовок відповіді з ім'ям репліки
    @app.middleware("http")
    async def add_instance_header(request: Request, call_next):
        response = await call_next(request)
        response.headers["X-Instance"] = f"{config.SERVICE_NAME}@{config.INSTANCE_ID}"
        return response

    # Health check для Docker і Traefik: несправна репліка поза балансуванням
    @app.get("/health", include_in_schema=False)
    async def health():
        ok = db.pool is not None and broker.is_connected
        return JSONResponse({"status": "UP" if ok else "DOWN", "instance": config.INSTANCE_ID},
                            status_code=200 if ok else 503)

    return app
