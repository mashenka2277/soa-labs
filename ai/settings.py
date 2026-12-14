"""Налаштування AI-агентів: .env і змінні оточення."""
import os
from pathlib import Path

from dotenv import load_dotenv

# Ключ і параметри з .env у корені репозиторію
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

# Система
API_URL = os.getenv("API_URL", "http://localhost")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

# LLM
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
LLM_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/openai/"
LLM_MODEL = os.getenv("LLM_MODEL", "gemini-3.5-flash-lite")
REASONING_EFFORT = os.getenv("REASONING_EFFORT", "low")

# Guardrails агента
MAX_TOKENS = int(os.getenv("MAX_TOKENS", "2048"))
TOKEN_BUDGET = int(os.getenv("TOKEN_BUDGET", "20000"))
MAX_STEPS = int(os.getenv("MAX_STEPS", "6"))
MAX_INPUT_CHARS = 1000
MAX_TOOL_OUTPUT = 2000

# MCP
MCP_READ_ONLY = os.getenv("MCP_READ_ONLY", "false").lower() == "true"
MCP_RATE_LIMIT = int(os.getenv("MCP_RATE_LIMIT", "20"))

# A2A
PRODUCER_PORT = 9101
CONSUMER_PORT = 9102
PRODUCER_URL = os.getenv("PRODUCER_URL", f"http://127.0.0.1:{PRODUCER_PORT}")
CONSUMER_URL = os.getenv("CONSUMER_URL", f"http://127.0.0.1:{CONSUMER_PORT}")
WATCH_SECONDS = float(os.getenv("WATCH_SECONDS", "10"))
