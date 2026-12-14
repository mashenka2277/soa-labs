#!/usr/bin/env bash
# GitHub як сторонній identity provider realm shipping
# Джерело значень: .env (GITHUB_CLIENT_ID, GITHUB_CLIENT_SECRET), секрет поза git
# Запуск: bash infra/keycloak/setup-github.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

# Значення змінної: оточення або .env
env_value() {
  [ -f .env ] || return 0
  { grep -E "^$1=" .env || true; } | tail -n 1 | cut -d= -f2- | tr -d "\"'\r"
}
GITHUB_CLIENT_ID="${GITHUB_CLIENT_ID:-$(env_value GITHUB_CLIENT_ID)}"
GITHUB_CLIENT_SECRET="${GITHUB_CLIENT_SECRET:-$(env_value GITHUB_CLIENT_SECRET)}"

# Перевірка наявності
if [ -z "$GITHUB_CLIENT_ID" ] || [ -z "$GITHUB_CLIENT_SECRET" ]; then
  echo "Set GITHUB_CLIENT_ID and GITHUB_CLIENT_SECRET in .env" >&2
  exit 1
fi
export GITHUB_CLIENT_ID GITHUB_CLIENT_SECRET

# kcadm у контейнері Keycloak, вхід адміністратора
docker compose exec -T -e GITHUB_CLIENT_ID -e GITHUB_CLIENT_SECRET keycloak bash -s <<'KCADM'
set -euo pipefail
KC=/opt/keycloak/bin/kcadm.sh
$KC config credentials --server http://localhost:8080 --realm master \
  --user "$KC_BOOTSTRAP_ADMIN_USERNAME" --password "$KC_BOOTSTRAP_ADMIN_PASSWORD" >/dev/null

# Локальне середовище без TLS: адмінка (realm master) по HTTP
$KC update realms/master -s sslRequired=NONE

# Параметри провайдера
ARGS=(-s enabled=true -s displayName=GitHub -s trustEmail=true
      -s "firstBrokerLoginFlowAlias=first broker login"
      -s "config.clientId=$GITHUB_CLIENT_ID" -s "config.clientSecret=$GITHUB_CLIENT_SECRET"
      -s config.syncMode=IMPORT -s "config.defaultScope=read:user user:email")

# Створення або оновлення
if $KC get identity-provider/instances/github -r shipping >/dev/null 2>&1; then
  $KC update identity-provider/instances/github -r shipping "${ARGS[@]}"
  echo "GitHub identity provider updated"
else
  $KC create identity-provider/instances -r shipping -s alias=github -s providerId=github "${ARGS[@]}"
  echo "GitHub identity provider created"
fi
echo "GitHub OAuth App callback URL: http://localhost:8080/realms/shipping/broker/github/endpoint"
KCADM
