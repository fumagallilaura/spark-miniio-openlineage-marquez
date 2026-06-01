# Fase 4 — Marquez

## Objetivo

Adicionar o Marquez como backend de lineage, enviando os eventos OpenLineage capturados na Fase 3 para visualização do grafo de dependências na sua UI.

---

## Visão geral da arquitetura

```
Postgres (customers) ──┐
                        │
MinIO/S3 (orders.csv) ──┼──→ Spark Job ───→ PostgreSQL DW (customer_360)
                        │         │
CSV ────────────────────┘         │ OpenLineage events
                                  ↓
                            ol_events.ndjson (local)
                                  │
                        ┌─────────┴──────────┐
                        ↓                    ↓
                  Marquez API          MinIO (arquivo)
                 :5050/api/v1    raw-data/openlineage/
                        │
                        ↓
                  Marquez Web UI
                     :3000

Airflow                          ← Fase 5
```

---

## O que foi feito

### 1. `docker-compose.yml` — novos serviços

#### `marquez-db-init`

Container auxiliar que cria o banco `marquez` no Postgres antes do Marquez iniciar. Executa uma única vez e encerra.

```yaml
marquez-db-init:
  image: postgres:16
  command: >
    sh -c "psql -h postgres -U lineage -d sources -c 'CREATE DATABASE marquez' 2>/dev/null || echo 'marquez db already exists'"
  depends_on:
    postgres:
      condition: service_healthy
  restart: "no"
```

#### `marquez`

API do Marquez. Usa o Postgres existente (banco `marquez`) via config montada em volume.

| Porta host | Porta container | Uso |
|-----------|-----------------|-----|
| `5050` | `5000` | API REST (OpenLineage + consultas) |
| `5051` | `5001` | Admin (health, métricas) |

> Porta 5050 no host porque o macOS reserva a 5000 para o AirPlay.

#### `marquez-web`

UI de visualização do grafo de lineage.

| Porta host | Porta container | Uso |
|-----------|-----------------|-----|
| `3000` | `3000` | Interface web |

### 2. `config/marquez.yml`

Arquivo de configuração do Marquez (montado via volume):

```yaml
server:
  applicationConnectors:
    - type: http
      port: 5000
  adminConnectors:
    - type: http
      port: 5001

db:
  driverClass: org.postgresql.Driver
  url: jdbc:postgresql://postgres:5432/marquez
  user: lineage
  password: lineage

migrateOnStartup: true
```

A env var `MARQUEZ_CONFIG=/usr/src/app/config.yml` é necessária para o container carregar este arquivo em vez da configuração padrão de desenvolvimento.

### 3. `spark_job.py` — função `send_to_marquez()`

Após o Spark encerrar, lê o `ol_events.ndjson` e posta cada evento individualmente no endpoint REST do Marquez:

```
POST http://localhost:5050/api/v1/lineage
Content-Type: application/json
```

O fluxo completo pós-job:

```
ol_events.ndjson
       │
       ├──→ send_to_marquez()   → 14 eventos → Marquez API
       │
       └──→ upload_events()     → MinIO s3://raw-data/openlineage/
```

### 4. `.env` — novas variáveis

```
OL_MARQUEZ_HOST=localhost
OL_MARQUEZ_PORT=5050
```

---

## Grafo de lineage capturado

O Marquez registra automaticamente as dependências detectadas pelo listener OpenLineage:

| Job | Inputs | Outputs |
|-----|--------|---------|
| `customer_360_etl.execute_save_into_data_source_command.customer_360` | `sources.customers`, `/orders/orders.csv` | `dw.customer_360` |
| `customer_360_etl.adaptive_spark_plan` | `sources.customers`, `/orders/orders.csv` | — |
| `customer_360_etl.collect_limit` | `/orders/orders.csv` | — |

---

## Como executar

```bash
# 1. Subir todos os serviços (incluindo Marquez)
docker compose up -d

# 2. Aguardar o Marquez inicializar (~15s) e verificar a API
curl http://localhost:5050/api/v1/namespaces

# 3. Executar o job
export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
.venv/bin/python spark_job.py
```

---

## Saída esperada

```
=== Phase 4 — customer_360 ETL + OpenLineage → Marquez + MinIO ===

→ Setting up DW database...
  ✓ customer_360 table ready.
→ Reading customers from PostgreSQL...
→ Reading orders from MinIO...
→ Aggregating orders per customer...
→ Joining customers + orders...
→ Writing customer_360 to DW...
  ✓ 50 rows written to dw.customer_360.
→ Sending OpenLineage events to Marquez...
  ✓ 14/14 events sent to Marquez (http://localhost:5050/api/v1/lineage)
→ Uploading OpenLineage events to MinIO...
  ✓ Events saved to s3://raw-data/openlineage/customer_360_etl_{timestamp}.ndjson

✓ ETL completed successfully.
```

## Verificação

**API — jobs no namespace:**
```bash
curl -s http://localhost:5050/api/v1/namespaces/openlineage-study/jobs | python3 -m json.tool
```

**UI — grafo de lineage:**

Acesse http://localhost:3000 e selecione o namespace `openlineage-study`.

---

## Próximas fases

| Fase | Objetivo |
|------|----------|
| **Fase 5** | Airflow orquestrando o Spark Job |
