"""Клієнт LLM: Google Gemini через OpenAI-сумісний endpoint."""
from openai import OpenAI

import settings

_client: OpenAI | None = None


def client() -> OpenAI:
    """Спільний клієнт OpenAI SDK."""
    global _client
    if _client is None:
        if not settings.GEMINI_API_KEY:
            raise RuntimeError("GEMINI_API_KEY is not set: add it to .env")
        _client = OpenAI(api_key=settings.GEMINI_API_KEY, base_url=settings.LLM_BASE_URL,
                         timeout=30, max_retries=2)
    return _client


def chat(messages: list[dict], **kwargs):
    """Запит до моделі з лімітами відповіді."""
    return client().chat.completions.create(
        model=settings.LLM_MODEL,
        messages=messages,
        max_tokens=settings.MAX_TOKENS,
        reasoning_effort=settings.REASONING_EFFORT,
        **kwargs,
    )


if __name__ == "__main__":
    # Доступні Flash-моделі: python ai/llm.py
    for model in client().models.list():
        if "flash" in model.id:
            print(model.id.removeprefix("models/"))
