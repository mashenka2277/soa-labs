"""MCP-сервер: можливості REST API системи для MCP-клієнтів (транспорт stdio).

Перевірка: npx @modelcontextprotocol/inspector .venv/bin/python ai/mcp_server.py
"""
import json
import logging
import sys
import time
from collections import deque
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ResourceError, ToolError
from mcp.types import ToolAnnotations
from pydantic import Field

import settings
import tools

# Аудит-лог у stderr (stdout зайнятий протоколом)
logging.basicConfig(stream=sys.stderr, level=logging.INFO, format="%(asctime)s mcp-audit: %(message)s")
audit = logging.getLogger("audit")
logging.getLogger("httpx").setLevel(logging.WARNING)

mcp = MCPServer(
    "shipping-tracker",
    instructions="Shipment tracking system: track parcels, list shipments, get price quotes"
                 " and register parcels. Payments and admin actions are not available.",
)


class RateLimiter:
    """Ліміт викликів за хвилину (ковзне вікно)."""

    def __init__(self, limit: int, window: float = 60.0) -> None:
        self.limit = limit
        self.window = window
        self.calls: deque[float] = deque()

    def check(self) -> None:
        now = time.monotonic()
        while self.calls and now - self.calls[0] > self.window:
            self.calls.popleft()
        if len(self.calls) >= self.limit:
            raise tools.ToolInputError(f"Rate limit exceeded: {self.limit} calls per minute")
        self.calls.append(now)


limiter = RateLimiter(settings.MCP_RATE_LIMIT)


def guarded(name: str, raw_args: dict, error=ToolError) -> str:
    """Виклик з guardrails: rate limit, валідація, аудит, обрізання відповіді."""
    shown = json.dumps(raw_args, ensure_ascii=False)
    try:
        limiter.check()
        result = tools.invoke(name, tools.validate(name, raw_args))
    except tools.ToolInputError as exc:
        audit.info("%s %s rejected: %s", name, shown, exc)
        raise error(str(exc)) from exc
    if isinstance(result, dict) and "error" in result:
        audit.info("%s %s failed: %s", name, shown, result["error"])
        raise error(result["error"])
    audit.info("%s %s ok", name, shown)
    return tools.dumps(result)


READ_ONLY = ToolAnnotations(read_only_hint=True, open_world_hint=False)


# Інструменти читання

@mcp.tool(annotations=READ_ONLY)
def track_shipment(ttn: Annotated[str, Field(description="Shipment TTN, exactly 14 digits")]) -> str:
    """Current status, route, payment state and movement history of a parcel."""
    return guarded("track_shipment", {"ttn": ttn})


@mcp.tool(annotations=READ_ONLY)
def list_shipments() -> str:
    """Latest parcels (up to 10)."""
    return guarded("list_shipments", {})


@mcp.tool(annotations=READ_ONLY)
def get_quote(weight_kg: Annotated[float, Field(description="Parcel weight in kg, up to 30")],
              from_city: Annotated[str, Field(description="Origin city, e.g. Kyiv")],
              to_city: Annotated[str, Field(description="Destination city, e.g. Lviv")]) -> str:
    """Delivery price between two cities."""
    return guarded("get_quote", {"weight_kg": weight_kg, "from_city": from_city, "to_city": to_city})


# Інструмент запису: лише поза режимом read-only

if not settings.MCP_READ_ONLY:
    @mcp.tool(annotations=ToolAnnotations(read_only_hint=False, destructive_hint=False,
                                          idempotent_hint=False, open_world_hint=False))
    def register_shipment(sender: Annotated[str, Field(description="Sender full name")],
                          recipient: Annotated[str, Field(description="Recipient full name")],
                          phone: Annotated[str, Field(description="Recipient phone, +380XXXXXXXXX")],
                          weight_kg: Annotated[float, Field(description="Parcel weight in kg, up to 30")],
                          from_branch: Annotated[str, Field(description="Origin branch, e.g. Kyiv-1")],
                          to_branch: Annotated[str, Field(description="Destination branch, e.g. Lviv-3")]) -> str:
        """Register a new parcel. Returns its TTN, route, price and status."""
        return guarded("register_shipment", {
            "sender": sender, "recipient": recipient, "phone": phone, "weight_kg": weight_kg,
            "from_branch": from_branch, "to_branch": to_branch,
        })


# Ресурс: картка посилки

@mcp.resource("shipping://shipments/{ttn}", name="shipment", mime_type="application/json")
def shipment_resource(ttn: str) -> str:
    """Parcel card with route and movement history."""
    return guarded("track_shipment", {"ttn": ttn}, error=ResourceError)


if __name__ == "__main__":
    audit.info("server started (read_only=%s, rate_limit=%s/min)", settings.MCP_READ_ONLY, settings.MCP_RATE_LIMIT)
    mcp.run(transport="stdio")
