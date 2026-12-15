"""Структуровані JSON-логи з trace ID і трасування OpenTelemetry (OTLP → Jaeger)."""
import logging
from datetime import datetime, timezone

from fastapi import FastAPI
from opentelemetry import propagate, trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from pythonjsonlogger.core import RESERVED_ATTRS
from pythonjsonlogger.json import JsonFormatter

from . import config

tracer = trace.get_tracer("shipping")  # трасувальник подій outbox і RabbitMQ


class _TraceFilter(logging.Filter):
    """Сервіс, репліка, trace_id і span_id активного спану в записі логу."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.service = config.SERVICE_NAME
        record.instance = config.INSTANCE_ID
        span = trace.get_current_span().get_span_context()
        if span.is_valid:
            record.trace_id = format(span.trace_id, "032x")
            record.span_id = format(span.span_id, "016x")
        return True


class _Formatter(JsonFormatter):
    """Час у форматі ISO 8601 (UTC, мілісекунди)."""

    def formatTime(self, record: logging.LogRecord, datefmt: str | None = None) -> str:
        return datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds")


def setup_logging() -> None:
    """JSON-логи: один об'єкт на рядок, далі бізнес-поля (ttn, event_type, message_id)."""
    handler = logging.StreamHandler()
    handler.addFilter(_TraceFilter())
    handler.setFormatter(_Formatter(
        "{asctime}{levelname}{service}{instance}{name}{message}", style="{",
        rename_fields={"asctime": "ts", "levelname": "level", "name": "logger", "message": "msg"},
        reserved_attrs=[*RESERVED_ATTRS, "color_message"],  # без кольорових дублікатів uvicorn
        json_ensure_ascii=False,
    ))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(logging.INFO)

    # Логи uvicorn через той самий формат
    for name in ("uvicorn", "uvicorn.error"):
        logging.getLogger(name).handlers = []
        logging.getLogger(name).propagate = True
    logging.getLogger("uvicorn.access").disabled = True  # заміна: власний журнал запитів з trace_id
    logging.getLogger("httpx").setLevel(logging.WARNING)


def setup_tracing() -> None:
    """Провайдер трас з експортом OTLP і автоінструментування httpx."""
    resource = Resource.create({"service.name": config.SERVICE_NAME,
                                "service.instance.id": config.INSTANCE_ID})
    provider = TracerProvider(resource=resource)
    if config.OTEL_ENDPOINT:  # експорт лише за наявності колектора
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    HTTPXClientInstrumentor().instrument()  # traceparent у вихідних HTTP-запитах


def instrument_app(app: FastAPI) -> None:
    """Автоінструментування FastAPI: спан на кожен вхідний запит."""
    FastAPIInstrumentor.instrument_app(app, excluded_urls="/health,/metrics",
                                       exclude_spans=["receive", "send"])


def inject() -> dict:
    """Поточний контекст трасування (W3C traceparent) для outbox і заголовків AMQP."""
    carrier: dict = {}
    propagate.inject(carrier)
    return carrier


def extract(carrier: dict | None) -> Context:
    """Контекст трасування з рядка outbox чи заголовків AMQP."""
    headers = {k: v.decode() if isinstance(v, bytes) else str(v) for k, v in (carrier or {}).items()}
    return propagate.extract(headers)
