"""REST-клієнт до системи через API gateway."""
import time

import httpx

import settings

_http = httpx.Client(base_url=settings.API_URL, timeout=10.0)


class ApiError(Exception):
    """Помилка API: HTTP-статус і опис."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(f"HTTP {status}: {detail}")
        self.status = status
        self.detail = detail


def _request(method: str, path: str, **kwargs):
    """Запит до gateway і розбір помилок."""
    try:
        response = _http.request(method, path, **kwargs)
    except httpx.HTTPError as exc:
        raise ApiError(503, f"System unavailable ({type(exc).__name__})") from exc
    if response.status_code >= 400:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        raise ApiError(response.status_code, str(detail))
    return response.json()


# Відправлення

def register_shipment(sender: str, recipient: str, phone: str, weight_kg: float,
                      from_branch: str, to_branch: str) -> dict:
    """Реєстрація посилки."""
    return _request("POST", "/api/shipments", json={
        "sender": sender, "recipient": recipient, "phone": phone, "weight_kg": weight_kg,
        "from_branch": from_branch, "to_branch": to_branch,
    })


def scan_shipment(ttn: str, point: str) -> dict:
    """Скан посилки в точці маршруту."""
    return _request("POST", f"/api/shipments/{ttn}/scans", json={"point": point})


def track_shipment(ttn: str) -> dict:
    """Трекінг: статус та історія руху."""
    return _request("GET", f"/api/shipments/track/{ttn}")


def list_shipments() -> list[dict]:
    """Останні відправлення."""
    return _request("GET", "/api/shipments")


# Оплата

def get_quote(weight_kg: float, from_city: str, to_city: str) -> dict:
    """Розрахунок вартості."""
    return _request("GET", "/api/billing/quote",
                    params={"weight_kg": weight_kg, "from_city": from_city, "to_city": to_city})


def pay_shipment(ttn: str) -> dict:
    """Оплата відправлення."""
    # Повтор: платіж створюється асинхронно за подією shipment.registered
    for attempt in range(5):
        try:
            return _request("POST", f"/api/billing/payments/{ttn}/pay")
        except ApiError as exc:
            if exc.status != 404 or attempt == 4:
                raise
            time.sleep(1)


# Сповіщення

def list_notifications(ttn: str) -> list[dict]:
    """Сповіщення клієнта за ТТН (фільтр на боці клієнта)."""
    return [n for n in _request("GET", "/api/notifications") if n["ttn"] == ttn]
