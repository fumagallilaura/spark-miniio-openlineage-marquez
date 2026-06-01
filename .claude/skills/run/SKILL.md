# Skill: run

Runs the full pipeline: seeds all data sources and then executes the Spark ETL job.

## When to invoke
When the user types `/run` or asks to "rodar o pipeline", "executar tudo", "rodar tudo", or similar.

## Steps

### 1. Verificar e subir containers

Execute:
```bash
docker compose ps --format json
```

Para cada serviço abaixo, verifique se está com `Status` = `running` e `Health` = `healthy` (quando aplicável):

| Serviço | Health check |
|---------|-------------|
| `openlineage-postgres` | deve estar `healthy` |
| `openlineage-minio` | deve estar `healthy` |
| `openlineage-marquez` | deve estar `running` |

Se algum estiver ausente, parado ou não-saudável, suba todos:
```bash
docker compose up -d
```

Após subir, aguarde os health checks passarem antes de prosseguir. Faça polling a cada 5s por até 60s:
```bash
docker compose ps
```
- Postgres e MinIO: espere `healthy`
- Marquez: após `running`, valide a API com `curl -s http://localhost:5050/api/v1/namespaces` — só prossiga quando retornar JSON válido

### 2. Instalar dependências Python

```bash
.venv/bin/pip install -r requirements.txt -q
```

Se o diretório `.venv` não existir, crie primeiro:
```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt -q
```

### 3. Rodar o seed

```bash
.venv/bin/python seed.py
```

### 4. Rodar o Spark job (customer_360)

```bash
export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
.venv/bin/python spark_job.py
```

### 5. Rodar o Email job (email_engagement)

```bash
export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
.venv/bin/python email_job.py
```

### 6. Reportar resultado

Confirme o sucesso informando:
- Quantos customers foram inseridos no seed
- Quantas linhas foram escritas em `dw.customer_360`
- Quantas linhas foram escritas em `dw.email_engagement`
- Quantos eventos OpenLineage cada job enviou ao Marquez
- Os caminhos MinIO onde os NDJSONs foram salvos

## Expected output
```
=== OpenLineage seed ===

→ Connecting to PostgreSQL...
  ✓ 50 customers inserted.
→ Connecting to MinIO...
  ✓ 200 orders uploaded to s3://raw-data/orders/orders.csv

✓ All sources seeded successfully.

=== Phase 4 — customer_360 ETL + OpenLineage → Marquez + MinIO ===

→ Setting up DW database...
  ✓ customer_360 table ready.
→ Reading customers from PostgreSQL...
→ Reading orders from MinIO...
→ Aggregating orders per customer...
→ Joining customers + orders...
→ Writing customer_360 to DW...
  ✓ 50 rows written to dw.customer_360.
→ Building email_engagement...
→ Writing email_engagement to DW...
  ✓ 50 rows written to dw.email_engagement.
→ Sending OpenLineage events to Marquez...
  ✓ 22/22 events sent to Marquez (http://localhost:5050/api/v1/lineage)
→ Uploading OpenLineage events to MinIO...
  ✓ Events saved to s3://raw-data/openlineage/customer_360_etl_{timestamp}.ndjson

✓ ETL completed successfully.
```
