"""Спільне для A2A-агентів: Agent Card, виконавець з guardrail, HTTP-застосунок, клієнт."""
import logging
import uuid

import httpx
import uvicorn
from a2a.client import A2ACardResolver, ClientConfig, create_client
from a2a.helpers import new_task_from_user_message, new_text_part
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import (AgentCapabilities, AgentCard, AgentInterface, AgentSkill, Message, Part, Role,
                       SendMessageRequest, TaskState)
from starlette.applications import Starlette

import guardrails


def setup_logging(name: str) -> logging.Logger:
    """Лог агента в консоль."""
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s {name}: %(message)s")
    for noisy in ("httpx", "a2a"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(name)


# Agent Card

def agent_card(name: str, description: str, url: str, skills: list[AgentSkill], streaming: bool) -> AgentCard:
    """Картка агента для discovery."""
    return AgentCard(
        name=name,
        description=description,
        version="1.0.0",
        supported_interfaces=[AgentInterface(url=url, protocol_binding="JSONRPC", protocol_version="1.0")],
        capabilities=AgentCapabilities(streaming=streaming),
        default_input_modes=["text/plain"],
        default_output_modes=["text/plain", "application/json"],
        skills=skills,
    )


# Виконавець задач

class GuardedExecutor(AgentExecutor):
    """Базовий виконавець: Task, guardrail вхідного повідомлення, обробка збоїв."""

    def __init__(self, log: logging.Logger) -> None:
        self.log = log

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        task = context.current_task or new_task_from_user_message(context.message)
        await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)
        text = context.get_user_input()
        self.log.info("task %s received: %s", task.id, text)
        # Guardrail: ін'єкція → Task rejected
        try:
            guardrails.check_input(text)
        except guardrails.GuardrailError as exc:
            self.log.warning("task %s rejected: %s", task.id, exc)
            await updater.reject(agent_message(updater, str(exc)))
            return
        await updater.start_work()
        try:
            await self.handle(text, updater)
        except Exception as exc:
            self.log.exception("task %s failed", task.id)
            await updater.failed(agent_message(updater, f"Task failed: {exc}"))

    async def handle(self, text: str, updater: TaskUpdater) -> None:
        raise NotImplementedError

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        raise NotImplementedError("Cancel is not supported")


def agent_message(updater: TaskUpdater, text: str) -> Message:
    """Текстове повідомлення агента."""
    return updater.new_agent_message([new_text_part(text)])


# HTTP-застосунок

def build_app(card: AgentCard, executor: AgentExecutor, lifespan=None) -> Starlette:
    """Agent Card і JSON-RPC endpoint."""
    handler = DefaultRequestHandler(agent_executor=executor, task_store=InMemoryTaskStore(), agent_card=card)
    routes = create_agent_card_routes(card) + create_jsonrpc_routes(handler, rpc_url="/")
    return Starlette(routes=routes, lifespan=lifespan)


def serve(app: Starlette, port: int) -> None:
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


# Клієнт A2A

async def discover(http: httpx.AsyncClient, base_url: str) -> AgentCard:
    """Пошук агента за його Agent Card."""
    return await A2ACardResolver(http, base_url).get_agent_card()


async def connect(http: httpx.AsyncClient, card: AgentCard, streaming: bool):
    return await create_client(card, client_config=ClientConfig(streaming=streaming, httpx_client=http))


def user_request(text: str) -> SendMessageRequest:
    """Запит message/send з текстом користувача."""
    message = Message(role=Role.ROLE_USER, message_id=str(uuid.uuid4()), parts=[Part(text=text)])
    return SendMessageRequest(message=message)


def state_name(state) -> str:
    """TASK_STATE_COMPLETED → completed."""
    return TaskState.Name(state).removeprefix("TASK_STATE_").lower()
