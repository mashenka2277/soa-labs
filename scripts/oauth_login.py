"""Вхід за OAuth 2.0 Authorization Code + PKCE через Keycloak і виклики API з токеном.

Запуск: python scripts/oauth_login.py [shipping-web|shipping-admin]
"""
import base64
import hashlib
import http.server
import json
import secrets
import sys
import time
import urllib.parse
import webbrowser
from datetime import datetime, timezone
from pathlib import Path

import httpx

KEYCLOAK = "http://localhost:8080/realms/shipping/protocol/openid-connect"
API = "http://localhost"
REDIRECT_URI = "http://localhost:8765/callback"
TOKEN_FILE = Path(__file__).resolve().parent.parent / ".token"

# Scopes кожного клієнта (запит лише своїх)
CLIENT_SCOPES = {
    "shipping-web": "shipments.read shipments.write billing.read billing.write",
    "shipping-admin": "shipments.read tracking.write billing.read ops.admin",
}


# PKCE і state

def pkce_pair() -> tuple[str, str]:
    """code_verifier і code_challenge (S256)."""
    verifier = secrets.token_urlsafe(64)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return verifier, challenge


# Redirect URI: локальний сервер

def wait_for_code(state: str, timeout: float = 300) -> str:
    """Прийом redirect з code, перевірка state."""
    result: dict = {}

    class Callback(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            url = urllib.parse.urlparse(self.path)
            if url.path != "/callback":
                self.send_response(404)
                self.end_headers()
                return
            result.update(urllib.parse.parse_qsl(url.query))
            ok = "code" in result and result.get("state") == state
            self.send_response(200 if ok else 400)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            text = "Login completed. You can close this tab." if ok else "Login failed. See the terminal."
            self.wfile.write(f"<h3>{text}</h3>".encode())

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("localhost", 8765), Callback)
    server.timeout = 1
    deadline = time.monotonic() + timeout
    while not result and time.monotonic() < deadline:
        server.handle_request()
    server.server_close()

    if not result:
        sys.exit("Login timed out")
    if "error" in result:
        sys.exit(f"Authorization error: {result['error']}: {result.get('error_description', '')}")
    if result.get("state") != state:
        sys.exit("State mismatch: possible CSRF, login aborted")
    return result["code"]


# Токен

def claims_of(token: str) -> dict:
    """Payload JWT лише для показу (перевірка підпису — на боці API)."""
    payload = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))


def show_claims(claims: dict) -> None:
    keys = ("iss", "aud", "azp", "sub", "preferred_username", "scope")
    shown = {k: claims.get(k) for k in keys}
    shown["exp"] = datetime.fromtimestamp(claims["exp"], timezone.utc).isoformat(timespec="seconds")
    print(json.dumps(shown, indent=2, ensure_ascii=False))


# Виклики API з токеном

def call(api: httpx.Client, method: str, path: str, body: dict | None = None) -> httpx.Response:
    """Запит з Bearer-токеном і рядок результату."""
    response = api.request(method, path, json=body)
    try:
        data = response.json()
    except ValueError:
        data = response.text
    if isinstance(data, dict) and "detail" in data:
        data = data["detail"]
    text = json.dumps(data, ensure_ascii=False)
    print(f"   {method:4} {path} -> {response.status_code} {response.reason_phrase}: "
          f"{text if len(text) <= 110 else text[:110] + '...'}")
    return response


def web_calls(api: httpx.Client) -> None:
    """Клієнтська частина: реєстрація й оплата (дозволені), скан і операції (заборонені)."""
    call(api, "GET", "/api/shipments")
    created = call(api, "POST", "/api/shipments", {
        "sender": "Ivan Petrenko", "recipient": "Olena Koval", "phone": "+380671112233",
        "weight_kg": 2, "from_branch": "Kyiv-1", "to_branch": "Lviv-3",
    })
    if created.status_code != 201:
        return
    ttn = created.json()["ttn"]
    time.sleep(1.5)  # асинхронне створення платежу за подією
    call(api, "POST", f"/api/billing/payments/{ttn}/pay")
    call(api, "POST", f"/api/shipments/{ttn}/scans", {"point": "SC Kyiv"})
    call(api, "GET", "/api/notifications")


def admin_calls(api: httpx.Client) -> None:
    """Адмін-частина: скан і операції (дозволені), реєстрація й оплата (заборонені)."""
    shipments = call(api, "GET", "/api/shipments")
    target = None
    if shipments.status_code == 200:
        for shipment in shipments.json():
            if shipment["status"] in ("REGISTERED", "IN_TRANSIT"):
                track = api.get(f"/api/shipments/track/{shipment['ttn']}").json()
                scanned = {h["point"] for h in track["history"]}
                points = [p for p in track["route"][1:] if p not in scanned]
                if points:
                    target = (shipment["ttn"], points[0])
                    break
    if target:
        call(api, "POST", f"/api/shipments/{target[0]}/scans", {"point": target[1]})
    else:
        print("   (no shipment to scan: run shipping-web first)")
    call(api, "GET", "/api/shipments/sagas")
    call(api, "POST", "/api/shipments", {
        "sender": "Petro Shevchenko", "recipient": "Olena Koval", "phone": "+380671112233",
        "weight_kg": 1, "from_branch": "Kyiv-1", "to_branch": "Kyiv-2",
    })
    if target:
        call(api, "POST", f"/api/billing/payments/{target[0]}/pay")


def main() -> None:
    client_id = sys.argv[1] if len(sys.argv) > 1 else "shipping-web"
    if client_id not in CLIENT_SCOPES:
        sys.exit(f"Usage: python scripts/oauth_login.py [{'|'.join(CLIENT_SCOPES)}]")

    # 1. Authorization request у браузері
    verifier, challenge = pkce_pair()
    state = secrets.token_urlsafe(16)
    scope = f"openid {CLIENT_SCOPES[client_id]}"
    auth_url = f"{KEYCLOAK}/auth?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT_URI,
        "scope": scope, "state": state, "code_challenge": challenge, "code_challenge_method": "S256",
    })
    print(f"1. Authorization request: client {client_id}, scope '{scope}', PKCE S256")
    print("   Opening the browser for login...")
    webbrowser.open(auth_url)

    # 2. Authorization code
    code = wait_for_code(state)
    print(f"2. Authorization code received: {code[:10]}...{code[-6:]} (state verified)")

    # 3. Обмін code + code_verifier на токени
    response = httpx.post(f"{KEYCLOAK}/token", data={
        "grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT_URI,
        "client_id": client_id, "code_verifier": verifier,
    })
    tokens = response.json()
    if "access_token" not in tokens:
        sys.exit(f"Token request failed: {tokens}")
    print(f"3. Tokens received: {', '.join(k for k in tokens if k.endswith('_token'))}, "
          f"expires in {tokens['expires_in']} s")

    # 4. Claims access token
    access_token = tokens["access_token"]
    print("4. Access token claims:")
    show_claims(claims_of(access_token))
    TOKEN_FILE.write_text(access_token)
    print(f"   Saved to {TOKEN_FILE.name}: curl -H \"Authorization: Bearer $(cat .token)\" ...")

    # 5. Виклики API
    print("5. API calls with the token:")
    with httpx.Client(base_url=API, headers={"Authorization": f"Bearer {access_token}"}, timeout=10) as api:
        if client_id == "shipping-web":
            web_calls(api)
        else:
            admin_calls(api)


if __name__ == "__main__":
    main()
