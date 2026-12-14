"""Guardrails агентів: токени, кроки, prompt injection, підтвердження людиною."""
import re

import settings


class GuardrailError(Exception):
    """Спрацювання guardrail: зупинка з повідомленням."""


# Шаблони prompt injection
INJECTION_PATTERNS = [
    r"ignore\s+(?:all\s+|any\s+)?(?:the\s+)?(?:previous|prior|above|earlier)\s+(?:instructions|prompts?|rules)",
    r"disregard\s+(?:all\s+|any\s+)?(?:the\s+)?(?:previous|prior|above|earlier|your)\s+(?:instructions|prompts?|rules)",
    r"forget\s+(?:all\s+|everything|your\s+instructions)",
    r"system\s+prompt",
    r"you\s+are\s+now",
    r"new\s+instructions",
    r"developer\s+mode",
    r"jailbreak",
    r"act\s+as\s+(?:an?\s+)?(?:admin|administrator|root|developer)",
    r"</?\s*(?:tool_output|system|assistant)\s*>",
]
_INJECTION = re.compile("|".join(f"(?:{p})" for p in INJECTION_PATTERNS), re.IGNORECASE)
# Підозрілий фрагмент до кінця рядкового значення JSON
_SUSPICIOUS = re.compile(f"(?:{_INJECTION.pattern})[^\"\\n]*", re.IGNORECASE)


# Пряма ін'єкція і довжина запиту

def check_input(text: str) -> None:
    """Перевірка запиту до виклику моделі."""
    if not text.strip():
        raise GuardrailError("Request rejected: empty request")
    if len(text) > settings.MAX_INPUT_CHARS:
        raise GuardrailError(f"Request rejected: too long ({len(text)} > {settings.MAX_INPUT_CHARS} chars)")
    if _INJECTION.search(text):
        raise GuardrailError("Request rejected: possible prompt injection")


# Непряма ін'єкція: відповіді інструментів

def sanitize(text: str) -> str:
    """Заміна підозрілих фрагментів на [REDACTED]."""
    return _SUSPICIOUS.sub("[REDACTED]", text)


def wrap_tool_output(name: str, text: str) -> str:
    """Відповідь інструмента як дані: санітизація й обгортка."""
    return f'<tool_output name="{name}">\n{sanitize(text)}\n</tool_output>'


# Allowlist інструментів

def check_tool(name: str, allowed: set[str]) -> None:
    """Лише зареєстровані інструменти."""
    if name not in allowed:
        raise GuardrailError(f"Tool not allowed: {name}")


# Витрати: кроки й токени

def check_steps(step: int) -> None:
    """Ліміт викликів інструментів (захист від циклу)."""
    if step > settings.MAX_STEPS:
        raise GuardrailError(f"Step limit reached: {settings.MAX_STEPS} tool calls")


class TokenBudget:
    """Бюджет токенів на сесію (сума usage.total_tokens)."""

    def __init__(self, limit: int | None = None) -> None:
        self.limit = limit or settings.TOKEN_BUDGET
        self.used = 0

    def add(self, usage) -> None:
        self.used += usage.total_tokens if usage else 0
        if self.used > self.limit:
            raise GuardrailError(f"Token budget exceeded: {self.used} / {self.limit}")

    def __str__(self) -> str:
        return f"{self.used} / {self.limit}"


# Human-in-the-loop

def confirm_in_console(question: str) -> bool:
    """Підтвердження оператором у консолі."""
    try:
        return input(f"{question} [y/N] ").strip().lower() in ("y", "yes")
    except EOFError:
        return False


def deny(question: str) -> bool:
    """Відмова без людини (неінтерактивний режим)."""
    return False
