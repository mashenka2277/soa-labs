"""Генератор навантаження для дашборду й алертів.

Запуск: python scripts/load.py [--duration 120] [--workers 4] [--token-file .token]
Публічні запити (quote, chain, track) завжди; з токеном — ще й дії за його scopes.
"""
import argparse
import base64
import json
import random
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path

BASE = "http://localhost"
TOKEN_FILE = Path(__file__).resolve().parent.parent / ".token"
CITIES = ["Kyiv", "Lviv", "Odesa", "Dnipro", "Kharkiv"]


def load_token(path: Path) -> tuple[str | None, set[str]]:
    """Токен з файлу і його scopes (без перевірки підпису: лише вибір дій)."""
    if not path.exists():
        return None, set()
    token = path.read_text().strip()
    try:
        payload = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    except (IndexError, ValueError):
        return None, set()
    if claims.get("exp", 0) < time.time():
        print(f"Token in {path.name} has expired, running public requests only")
        return None, set()
    return token, set(claims.get("scope", "").split())


def call(method: str, path: str, token: str | None = None, body: dict | None = None) -> tuple[int, dict | list | None]:
    """HTTP-запит через gateway; статус і JSON-відповідь."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(BASE + path, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, None
    except (urllib.error.URLError, TimeoutError):
        return 0, None


class Load:
    """Робочі потоки з випадковою сумішшю запитів."""

    def __init__(self, token: str | None, scopes: set[str]) -> None:
        self.token, self.scopes = token, scopes
        self.ttns: list[str] = []
        self.stats: Counter = Counter()
        self.lock = threading.Lock()

    def record(self, name: str, status: int) -> None:
        """Облік відповіді за дією і статусом."""
        with self.lock:
            self.stats[f"{name} {status}"] += 1

    def step(self) -> None:
        """Один запит: вибір дії за доступними scopes."""
        actions = ["quote", "quote", "chain"]
        if self.ttns:
            actions += ["track"] * 4
        if "shipments.write" in self.scopes:
            actions.append("register")
        if "billing.write" in self.scopes and self.ttns:
            actions.append("pay")
        if "tracking.write" in self.scopes and self.ttns:
            actions.append("scan")
        if "shipments.read" in self.scopes:
            actions.append("list")
        action = random.choice(actions)

        if action == "quote":
            a, b = random.choice(CITIES), random.choice(CITIES)
            status, _ = call("GET", f"/api/billing/quote?weight_kg={random.randint(1, 20)}&from_city={a}&to_city={b}")
        elif action == "chain":
            status, _ = call("GET", "/api/shipments/chain")
        elif action == "track":
            status, _ = call("GET", f"/api/shipments/track/{random.choice(self.ttns)}")
        elif action == "register":
            a, b = random.choice(CITIES), random.choice(CITIES)
            status, data = call("POST", "/api/shipments", self.token, {
                "sender": "Load Test", "recipient": "Load Test", "phone": "+380500000000",
                "weight_kg": random.randint(1, 20), "from_branch": f"{a}-1", "to_branch": f"{b}-2"})
            if status == 201:
                with self.lock:
                    self.ttns.append(data["ttn"])
        elif action == "pay":
            status, _ = call("POST", f"/api/billing/payments/{random.choice(self.ttns)}/pay", self.token)
        elif action == "scan":
            ttn = random.choice(self.ttns)
            _, tracked = call("GET", f"/api/shipments/track/{ttn}")
            point = (tracked or {}).get("route", ["?", "?"])[1]
            status, _ = call("POST", f"/api/shipments/{ttn}/scans", self.token, {"point": point})
        else:
            status, data = call("GET", "/api/shipments", self.token)
            if status == 200 and data:
                with self.lock:
                    self.ttns = list({*self.ttns, *(s["ttn"] for s in data)})[-200:]
        self.record(action, status)

    def worker(self, until: float) -> None:
        """Цикл запитів одного потоку до кінця тесту."""
        while time.time() < until:
            self.step()
            time.sleep(random.uniform(0.05, 0.25))


def main() -> None:
    parser = argparse.ArgumentParser(description="Load generator for the Shipping Tracker API")
    parser.add_argument("--duration", type=int, default=120, help="seconds to run")
    parser.add_argument("--workers", type=int, default=4, help="parallel workers")
    parser.add_argument("--token-file", type=Path, default=TOKEN_FILE, help="access token from oauth_login.py")
    args = parser.parse_args()

    token, scopes = load_token(args.token_file)
    print(f"Scopes from {args.token_file.name}: {', '.join(sorted(scopes)) or 'none (public requests only)'}")
    load = Load(token, scopes)

    # Початковий список ТТН для трекінгу
    if "shipments.read" in scopes:
        load.step()

    until = time.time() + args.duration
    threads = [threading.Thread(target=load.worker, args=(until,), daemon=True) for _ in range(args.workers)]
    for thread in threads:
        thread.start()
    try:
        while any(t.is_alive() for t in threads):
            threads[0].join(10)
            print(f"{max(0, int(until - time.time())):>4}s left, {sum(load.stats.values())} requests")
    except KeyboardInterrupt:
        print("Stopped")

    # Підсумок за типами запитів і статусами
    print("Requests by action and status:")
    for key, count in sorted(load.stats.items()):
        print(f"  {key}: {count}")


if __name__ == "__main__":
    main()
