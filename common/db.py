"""Доступ до PostgreSQL: власна база для кожного сервісу (database per service)."""
import asyncio
import json

import asyncpg

from . import config

pool: asyncpg.Pool | None = None  # спільний пул з'єднань


async def _init(conn: asyncpg.Connection) -> None:
    """Кодек JSONB: списки й словники Python у JSONB-колонках."""
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def connect(schema_sql: str) -> None:
    """Пул з'єднань і створення схеми."""
    global pool

    # Повторні спроби підключення, поки Postgres стартує
    for _ in range(30):
        try:
            pool = await asyncpg.create_pool(config.DATABASE_URL, min_size=1, max_size=10, init=_init)
            break
        except (OSError, asyncpg.PostgresError):
            await asyncio.sleep(2)
    else:
        raise RuntimeError("PostgreSQL is unavailable")

    # Створення схеми під advisory lock: одна репліка за раз
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock(1)")
        try:
            await conn.execute(schema_sql)
        finally:
            await conn.execute("SELECT pg_advisory_unlock(1)")
