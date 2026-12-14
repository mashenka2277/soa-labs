"""Перевірка JWT від Keycloak і OAuth scopes (resource server)."""
import asyncio
import logging
import os

import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

# Налаштування
AUTH_ENABLED = os.getenv("AUTH_ENABLED", "false").lower() == "true"
ISSUER = os.getenv("OIDC_ISSUER", "http://localhost:8080/realms/shipping")
JWKS_URL = os.getenv("OIDC_JWKS_URL", f"{ISSUER}/protocol/openid-connect/certs")
AUDIENCE = os.getenv("OIDC_AUDIENCE", "shipping-api")
REALM = "shipping"

log = logging.getLogger("auth")
_jwks = jwt.PyJWKClient(JWKS_URL, cache_keys=True, lifespan=300, timeout=5)  # кеш ключів JWKS
_bearer = HTTPBearer(auto_error=False)


def _challenge(status: int, description: str, error: str | None = None, scope: str | None = None) -> HTTPException:
    """Відповідь 401/403 із заголовком WWW-Authenticate (RFC 6750)."""
    params = [f'realm="{REALM}"']
    if error:
        params.append(f'error="{error}"')
        params.append(f'error_description="{description.replace(chr(34), chr(39))}"')
    if scope:
        params.append(f'scope="{scope}"')
    return HTTPException(status, detail=description, headers={"WWW-Authenticate": "Bearer " + ", ".join(params)})


def _decode(token: str) -> dict:
    """Підпис RS256 за JWKS, iss, aud, exp."""
    key = _jwks.get_signing_key_from_jwt(token)
    return jwt.decode(token, key.key, algorithms=["RS256"], audience=AUDIENCE, issuer=ISSUER,
                      options={"require": ["exp", "iat", "iss", "aud", "sub"]})


async def verify_token(token: str) -> dict:
    """Claims валідного токена або 401."""
    try:
        return await asyncio.to_thread(_decode, token)  # запит JWKS без блокування циклу подій
    except jwt.PyJWKClientConnectionError as exc:
        log.warning("JWKS unavailable: %s", exc)
        raise HTTPException(503, "Authorization server unavailable") from exc
    except jwt.PyJWTError as exc:
        raise _challenge(401, f"Invalid token: {exc}", error="invalid_token") from exc


def require_scopes(*scopes: str):
    """Залежність FastAPI: валідний JWT і всі потрібні scopes."""

    async def dependency(credentials: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> dict | None:
        if not AUTH_ENABLED:
            return None
        # Немає токена: 401 без коду помилки
        if credentials is None:
            raise _challenge(401, "Bearer token required")
        claims = await verify_token(credentials.credentials)
        # Недостатньо scopes: 403
        granted = set(claims.get("scope", "").split())
        missing = [s for s in scopes if s not in granted]
        if missing:
            log.info("denied %s for %s: missing %s", claims.get("azp"), claims.get("preferred_username"), missing)
            raise _challenge(403, f"Insufficient scope: requires {' '.join(scopes)}",
                             error="insufficient_scope", scope=" ".join(scopes))
        return claims

    return dependency
