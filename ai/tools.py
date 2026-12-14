"""Інструменти для LLM: опис, валідація аргументів, виклик API."""
import json
from dataclasses import dataclass
from typing import Annotated, Callable

from pydantic import BaseModel, ConfigDict, Field, ValidationError

import api_client
import settings

# Обмежені типи аргументів (least privilege)
Ttn = Annotated[str, Field(pattern=r"^\d{14}$", description="Shipment TTN, exactly 14 digits")]
Phone = Annotated[str, Field(pattern=r"^\+380\d{9}$", description="Client phone, format +380XXXXXXXXX")]
Branch = Annotated[str, Field(pattern=r"^[A-Z][a-z]+-\d{1,3}$", description="Branch, format City-N, e.g. Kyiv-1")]
City = Annotated[str, Field(pattern=r"^[A-Z][a-z]+$", description="City name, e.g. Kyiv")]
Point = Annotated[str, Field(pattern=r"^(SC [A-Z][a-z]+|[A-Z][a-z]+-\d{1,3})$",
                             description="Route point: sorting center 'SC City' or branch 'City-N'")]
Name = Annotated[str, Field(min_length=2, max_length=60, pattern=r"^[A-Za-z][A-Za-z .'-]*$",
                            description="Person full name in Latin letters")]
Weight = Annotated[float, Field(gt=0, le=30, description="Parcel weight in kg, more than 0 and up to 30")]


class Args(BaseModel):
    """Базова модель аргументів: зайві поля заборонені."""
    model_config = ConfigDict(extra="forbid")


class NoArgs(Args):
    pass


class TtnArgs(Args):
    ttn: Ttn


class QuoteArgs(Args):
    weight_kg: Weight
    from_city: City
    to_city: City


class RegisterArgs(Args):
    sender: Name
    recipient: Name
    phone: Phone
    weight_kg: Weight
    from_branch: Branch
    to_branch: Branch


class ScanArgs(Args):
    ttn: Ttn
    point: Point


# Відбір полів відповіді

def _shipment_view(s: dict) -> dict:
    return {"ttn": s["ttn"], "status": s["status"], "route": s["route"], "paid": s["paid"], "price": s["price"],
            "history": [f"{h['point']}: {h['status']}" for h in s["history"]]}


def _list_view(rows: list[dict]) -> list[dict]:
    return [{k: r[k] for k in ("ttn", "status", "from_branch", "to_branch")} for r in rows[:10]]


@dataclass(frozen=True)
class Tool:
    """Інструмент: опис для моделі, модель аргументів, виклик API."""
    name: str
    description: str
    args: type[Args]
    call: Callable
    view: Callable = lambda result: result
    confirm: str | None = None  # питання для людини перед викликом


# Реєстр інструментів (allowlist)
TOOLS: dict[str, Tool] = {t.name: t for t in [
    Tool("register_shipment", "Register a new parcel. Returns its TTN, route, price and status.",
         RegisterArgs, api_client.register_shipment,
         lambda r: {k: r[k] for k in ("ttn", "route", "price", "status")}),
    Tool("scan_shipment", "Scan a parcel at a point of its route (sorting center or destination branch).",
         ScanArgs, api_client.scan_shipment),
    Tool("track_shipment", "Get current status, route, payment state and movement history of a parcel.",
         TtnArgs, api_client.track_shipment, _shipment_view),
    Tool("list_shipments", "List the latest parcels (up to 10).", NoArgs, api_client.list_shipments, _list_view),
    Tool("get_quote", "Calculate the delivery price between two cities.", QuoteArgs, api_client.get_quote,
         lambda r: {"price": r["price"]}),
    Tool("pay_shipment", "Pay for a registered parcel. Requires confirmation by a human operator.",
         TtnArgs, api_client.pay_shipment,
         lambda r: {k: r[k] for k in ("ttn", "amount", "status")},
         confirm="Confirm payment for {ttn}?"),
    Tool("list_notifications", "List SMS notifications the client received for a parcel.",
         TtnArgs, api_client.list_notifications, lambda rows: [n["text"] for n in reversed(rows)]),
]}


class ToolInputError(Exception):
    """Невалідні аргументи інструмента."""


def openai_schema(tool: Tool) -> dict:
    """Опис інструмента у форматі function calling (спрощена JSON Schema)."""
    schema = tool.args.model_json_schema()
    properties = {name: {"type": prop["type"], "description": prop.get("description", "")}
                  for name, prop in schema.get("properties", {}).items()}
    return {"type": "function", "function": {
        "name": tool.name,
        "description": tool.description,
        "parameters": {"type": "object", "properties": properties, "required": schema.get("required", [])},
    }}


def validate(name: str, arguments: str | dict) -> Args:
    """Валідація аргументів до звернення до API."""
    try:
        raw = json.loads(arguments or "{}") if isinstance(arguments, str) else arguments
        return TOOLS[name].args.model_validate(raw)
    except json.JSONDecodeError as exc:
        raise ToolInputError("Invalid arguments: not a JSON object") from exc
    except ValidationError as exc:
        problems = "; ".join(f"{'.'.join(map(str, e['loc'])) or 'arguments'}: {e['msg']}" for e in exc.errors())
        raise ToolInputError(f"Invalid arguments: {problems}") from exc


def invoke(name: str, args: Args) -> dict | list:
    """Виклик API; помилки API як дані для моделі."""
    tool = TOOLS[name]
    try:
        return tool.view(tool.call(**args.model_dump()))
    except api_client.ApiError as exc:
        return {"error": str(exc)}


def dumps(result) -> str:
    """JSON-результат, обрізаний до ліміту."""
    text = json.dumps(result, ensure_ascii=False, default=str)
    if len(text) > settings.MAX_TOOL_OUTPUT:
        text = text[:settings.MAX_TOOL_OUTPUT] + "...(truncated)"
    return text
