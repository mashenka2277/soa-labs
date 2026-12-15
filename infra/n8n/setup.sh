#!/usr/bin/env bash
# Воркфлоу інцидент-тікетів і credential GitHub у n8n
# Джерело токена: .env (N8N_GITHUB_TOKEN), токен поза git і поза експортом воркфлоу
# Запуск: bash infra/n8n/setup.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

# Значення змінної: оточення або .env
env_value() {
  [ -f .env ] || return 0
  { grep -E "^$1=" .env || true; } | tail -n 1 | cut -d= -f2- | tr -d "\"'\r"
}
N8N_GITHUB_TOKEN="${N8N_GITHUB_TOKEN:-$(env_value N8N_GITHUB_TOKEN)}"

# Перевірка наявності
if [ -z "$N8N_GITHUB_TOKEN" ]; then
  echo "Set N8N_GITHUB_TOKEN in .env" >&2
  exit 1
fi
export N8N_GITHUB_TOKEN

# Імпорт у контейнері n8n: credential, воркфлоу, публікація
docker compose exec -T -e N8N_GITHUB_TOKEN n8n sh -s <<'N8N'
set -eu
umask 077
CRED=/tmp/github-credential.json
trap 'rm -f "$CRED"' EXIT

# Credential GitHub API (шифрування в базі n8n)
printf '[{"id":"GhIncidentsCred1","name":"GitHub incidents","type":"githubApi","data":{"accessToken":"%s","server":"%s"}}]' \
  "$N8N_GITHUB_TOKEN" "$GITHUB_API_URL" > "$CRED"
n8n import:credentials --input="$CRED"

# Воркфлоу з репозиторію і його публікація (production webhook /webhook/alerts)
n8n import:workflow --input=/workflows/incident-workflow.json
n8n publish:workflow --id=IncidentAlerts01
N8N

# Перезапуск: реєстрація webhook опублікованого воркфлоу
docker compose restart n8n
echo "n8n workflow imported and published: http://localhost:5678"
