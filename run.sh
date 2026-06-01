#!/usr/bin/env bash
set -euo pipefail

export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"

VENV=".venv"
MARQUEZ_API="http://localhost:5050/api/v1/namespaces"

# ── Helpers ───────────────────────────────────────────────────────────────────

log()  { echo "→ $*"; }
ok()   { echo "  ✓ $*"; }
fail() { echo "  ✗ $*" >&2; exit 1; }

wait_for() {
  local label="$1" cmd="$2" tries=12
  for i in $(seq 1 $tries); do
    eval "$cmd" &>/dev/null && { ok "$label pronto"; return 0; }
    echo "  ... aguardando $label ($i/$tries)"
    sleep 5
  done
  fail "$label não ficou pronto em 60s"
}

# ── 1. Containers ─────────────────────────────────────────────────────────────

log "Verificando containers Docker..."

POSTGRES_OK=$(docker compose ps --format json 2>/dev/null | python3 -c "
import sys, json
for line in sys.stdin:
    c = json.loads(line.strip())
    if c.get('Name') == 'openlineage-postgres' and c.get('Health') == 'healthy':
        print('yes')
" 2>/dev/null || true)

MINIO_OK=$(docker compose ps --format json 2>/dev/null | python3 -c "
import sys, json
for line in sys.stdin:
    c = json.loads(line.strip())
    if c.get('Name') == 'openlineage-minio' and c.get('Health') == 'healthy':
        print('yes')
" 2>/dev/null || true)

MARQUEZ_OK=$(docker compose ps --format json 2>/dev/null | python3 -c "
import sys, json
for line in sys.stdin:
    c = json.loads(line.strip())
    if c.get('Name') == 'openlineage-marquez' and c.get('State') == 'running':
        print('yes')
" 2>/dev/null || true)

if [[ "$POSTGRES_OK" == "yes" && "$MINIO_OK" == "yes" && "$MARQUEZ_OK" == "yes" ]]; then
  ok "Todos os containers estão rodando"
else
  log "Subindo containers..."
  docker compose up -d
  wait_for "PostgreSQL" "docker compose ps openlineage-postgres | grep -q healthy"
  wait_for "MinIO"      "docker compose ps openlineage-minio | grep -q healthy"
  wait_for "Marquez"    "curl -sf $MARQUEZ_API"
fi

# Garante que a API do Marquez responde mesmo se os containers já estavam up
wait_for "Marquez API" "curl -sf $MARQUEZ_API"

# ── 2. Dependências Python ────────────────────────────────────────────────────

log "Verificando dependências Python..."
if [[ ! -d "$VENV" ]]; then
  log "Criando venv com Python 3.12..."
  python3.12 -m venv "$VENV"
fi
"$VENV/bin/pip" install -r requirements.txt -q
ok "Dependências instaladas"

# ── 3. Seed ───────────────────────────────────────────────────────────────────

log "Rodando seed..."
"$VENV/bin/python" seed.py

# ── 4. Spark job — customer_360 ───────────────────────────────────────────────

log "Rodando spark_job.py (customer_360)..."
"$VENV/bin/python" spark_job.py

# ── 5. Email job — email_engagement ──────────────────────────────────────────

log "Rodando email_job.py (email_engagement)..."
"$VENV/bin/python" email_job.py

echo ""
echo "✓ Pipeline completo."
