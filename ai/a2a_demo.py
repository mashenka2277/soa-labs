"""Демо A2A: завдання consumer-агенту і кроки його виконання.

Запуск: python ai/a2a_demo.py ["<task>"]
"""
import asyncio
import json
import sys

import httpx
from a2a.helpers import get_data_parts, get_message_text

import settings
from a2a_common import connect, discover, state_name, user_request

DEFAULT_TASK = ("Register a 1.5 kg parcel from Kyiv-1 to Odesa-2 for Olena Koval, phone +380671112233,"
                " sender Ivan Petrenko, then scan it at SC Kyiv.")


async def main(text: str) -> None:
    async with httpx.AsyncClient(timeout=180) as http:
        card = await discover(http, settings.CONSUMER_URL)
        print(f"consumer agent: {card.name} (skills: {', '.join(s.id for s in card.skills)})")
        print(f"task: {text}\n")
        client = await connect(http, card, streaming=True)
        async for response in client.send_message(user_request(text)):
            # Статуси задачі
            if response.HasField("status_update"):
                status = response.status_update.status
                note = get_message_text(status.message)
                print(f"[{state_name(status.state)}]" + (f" {note}" if note else ""))
            # Артефакти: дайджест і дані
            elif response.HasField("artifact_update"):
                artifact = response.artifact_update.artifact
                for part in artifact.parts:
                    if part.text:
                        print(f"\ndigest: {part.text}")
                for data in get_data_parts(artifact.parts):
                    print(f"data: {json.dumps(data, ensure_ascii=False)}\n")
            elif response.HasField("task"):
                print(f"[{state_name(response.task.status.state)}] task {response.task.id}")


if __name__ == "__main__":
    asyncio.run(main(" ".join(sys.argv[1:]) or DEFAULT_TASK))
