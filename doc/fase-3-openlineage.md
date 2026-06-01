# Fase 3 — OpenLineage

## Objetivo

Instrumentar o Spark Job da Fase 2 com o listener automático do OpenLineage, capturando os eventos de lineage gerados durante a execução e persistindo-os no MinIO em formato NDJSON.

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
                                  ↓
                        MinIO → s3://raw-data/openlineage/
                                customer_360_etl_{timestamp}.ndjson

Marquez UI                       ← Fase 4
Airflow                          ← Fase 5
```

---

## O que foi feito

### 1. `spark_job.py` — atualizações

#### Listener automático do OpenLineage

O Spark foi configurado com o listener `OpenLineageSparkListener`, que intercepta todos os eventos do ciclo de vida das operações Spark sem nenhuma mudança no código ETL:

```python
.config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
.config("spark.openlineage.transport.type", "file")
.config("spark.openlineage.transport.location", "ol_events.ndjson")
.config("spark.openlineage.namespace", OL_NAMESPACE)
```

O arquivo `ol_events.ndjson` é limpo antes de cada execução para garantir que cada run produza seu próprio conjunto de eventos.

#### Função `upload_events()`

Após o Spark encerrar, faz upload do `ol_events.ndjson` para o MinIO com um nome de arquivo versionado por timestamp:

```
s3://raw-data/openlineage/customer_360_etl_{YYYYMMDD_HHMMSS}.ndjson
```

O arquivo local é removido após o upload.

### 2. `download_jars.sh` — atualização

Adicionado o download do JAR do listener:

| JAR | Versão | Finalidade |
|-----|--------|-----------|
| `openlineage-spark_2.12-*.jar` | 1.18.0 | Listener que captura eventos OpenLineage do Spark |

### 3. `.env` — atualização

Adicionada a variável:

```
OL_NAMESPACE=openlineage-study
```

---

## Eventos capturados

Cada execução do job gera um arquivo NDJSON com um evento por linha. Uma execução típica produz **14 eventos**:

| Evento | Descrição |
|--------|-----------|
| `[START] customer_360_etl` | Início do job |
| `[START] ...collect_limit` | Início do `count()` final |
| `[RUNNING] ...collect_limit` | Progresso do `count()` |
| `[COMPLETE] ...collect_limit` | Fim do `count()` |
| `[START] ...execute_save_into_data_source_command.customer_360` | Início da escrita no DW |
| `[START] ...adaptive_spark_plan` | Início do plano adaptativo (join + agg) |
| `[RUNNING] ...adaptive_spark_plan` | Progresso do plano (múltiplos) |
| `[COMPLETE] ...adaptive_spark_plan` | Fim do plano |
| `[COMPLETE] ...execute_save_into_data_source_command.customer_360` | Fim da escrita |
| `[COMPLETE] customer_360_etl` | Fim do job |

Cada evento segue a especificação OpenLineage e contém: inputs, outputs, schema das tabelas e metadados do job.

---

## Como executar

```bash
# 1. Baixar os JARs (apenas na primeira vez ou após atualização)
bash download_jars.sh

# 2. Garantir que os containers estão rodando
docker compose up -d

# 3. Executar o job
export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
.venv/bin/python spark_job.py
```

---

## Saída esperada

```
=== Phase 3 — customer_360 ETL + OpenLineage ===

→ Setting up DW database...
  ✓ customer_360 table ready.
→ Reading customers from PostgreSQL...
→ Reading orders from MinIO...
→ Aggregating orders per customer...
→ Joining customers + orders...
→ Writing customer_360 to DW...
  ✓ 50 rows written to dw.customer_360.
→ Uploading OpenLineage events to MinIO...
  ✓ Events saved to s3://raw-data/openlineage/customer_360_etl_20260530_192817.ndjson

✓ ETL completed successfully.
```

## Verificação

**Listar arquivos de eventos no MinIO Console:**

Acesse http://localhost:9001 com `minioadmin` / `minioadmin` e navegue até `raw-data/openlineage/`.

**Inspecionar eventos via Python:**

```python
from minio import Minio
import json

client = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
objs = list(client.list_objects("raw-data", prefix="openlineage/", recursive=True))

latest = sorted(objs, key=lambda x: x.last_modified)[-1]
data = client.get_object("raw-data", latest.object_name).read().decode()
events = [json.loads(l) for l in data.strip().splitlines()]

for e in events:
    print(f'[{e["eventType"]}] {e["job"]["name"]}')
```

---

## Próximas fases

| Fase | Objetivo |
|------|----------|
| **Fase 4** | Marquez como backend de lineage e visualização do grafo de dependências |
| **Fase 5** | Airflow orquestrando o Spark Job |
