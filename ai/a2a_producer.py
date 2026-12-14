"""A2A producer-агент (:9101): продукування подій у систему через її API.

Запуск: python ai/a2a_producer.py
"""
import asyncio

from a2a.helpers import new_data_part, new_text_part
from a2a.types import AgentSkill

import agent
import guardrails
import settings
from a2a_common import GuardedExecutor, agent_card, agent_message, build_app, serve, setup_logging

log = setup_logging("producer-agent")

# Навички агента та інструменти, що їх реалізують
SKILLS = [
    AgentSkill(
        id="register_shipment",
        name="Register shipment",
        description="Registers a parcel from a natural-language order. The system publishes"
                    " the shipment.registered event.",
        tags=["shipment", "register", "producer"],
        examples=["Register a 2 kg parcel from Kyiv-1 to Lviv-3 for Olena Koval,"
                  " phone +380671112233, sender Ivan Petrenko"],
    ),
    AgentSkill(
        id="scan_shipment",
        name="Scan shipment",
        description="Scans a parcel at a route point. The system publishes the shipment.scanned"
                    " event (shipment.arrived at the destination branch).",
        tags=["shipment", "scan", "producer"],
        examples=["Scan shipment 59000000000000 at SC Kyiv"],
    ),
]
TOOLS = ["register_shipment", "scan_shipment"]


def produced_event(call: agent.Call) -> str:
    """Подія, яку система публікує після виклику."""
    if call.name == "register_shipment":
        return "shipment.registered"
    return "shipment.arrived" if call.result.get("status") == "ARRIVED" else "shipment.scanned"


class ProducerExecutor(GuardedExecutor):
    """LLM обирає навичку й аргументи, агент викликає API."""

    async def handle(self, text, updater) -> None:
        # Без людини: дії з підтвердженням відхиляються
        result = await asyncio.to_thread(agent.run, text, allowed=TOOLS, confirm=guardrails.deny, log=log.info)
        if result.error:
            await updater.failed(agent_message(updater, result.error))
            return
        done = [c for c in result.calls if isinstance(c.result, dict) and "error" not in c.result]
        data = {"events": [produced_event(c) for c in done], "tokens": str(result.tokens)}
        if done:
            data.update(ttn=done[-1].result["ttn"], status=done[-1].result["status"])
        log.info("produced %s, tokens %s", data["events"] or "no events", result.tokens)
        await updater.add_artifact([new_text_part(result.answer), new_data_part(data)], name="producer-result")
        await updater.complete()


card = agent_card(
    "Shipment Producer Agent",
    "AI agent that produces events in the shipment tracking system: registers and scans parcels.",
    f"{settings.PRODUCER_URL}/", SKILLS, streaming=False,
)
app = build_app(card, ProducerExecutor(log))

if __name__ == "__main__":
    log.info("listening on %s, model %s", settings.PRODUCER_URL, settings.LLM_MODEL)
    serve(app, settings.PRODUCER_PORT)
