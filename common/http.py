"""Синхронні REST-виклики інших сервісів через API gateway."""
import httpx

from . import config

_client: httpx.AsyncClient | None = None  # спільний HTTP-клієнт, створюється при першому виклику


def client() -> httpx.AsyncClient:
    """HTTP-клієнт gateway: вибір репліки й балансування на боці gateway."""
    global _client
    if _client is None:
        _client = httpx.AsyncClient(base_url=config.GATEWAY_URL, timeout=3.0)
    return _client


async def get_json(path: str, params: dict | None = None) -> dict:
    """GET-запит із JSON-відповіддю; виняток при статусі не 2xx."""
    response = await client().get(path, params=params)
    response.raise_for_status()
    return response.json()
