# OpenLineage Study Project

Projeto de estudo sobre **Data Lineage** usando um stack local com PostgreSQL, MinIO, Apache Spark, OpenLineage e Marquez. O objetivo é aprender na prática como rastrear a origem e o fluxo dos dados em um pipeline ETL.

> **Este projeto é para fins educacionais.** Credenciais, configurações e decisões arquiteturais foram simplificadas intencionalmente.

---

## Arquitetura geral

```
PostgreSQL (sources)          MinIO
  └── customers        └── orders.csv
          │                    │
          └────────┬───────────┘
                   ↓
              spark_job.py
                   │ OpenLineage events
                   ↓
          dw.customer_360
                   │
              email_job.py
                   │ OpenLineage events
                   ↓
        dw.email_engagement
                   │
          ┌────────┴────────┐
          ↓                 ↓
       Marquez           MinIO
      (lineage)     (events NDJSON)
```

---

## Fases

### Fase 1 — Catalog Básico ✅

Criação das fontes de dados com dados mockados.

| Componente | Detalhe |
|-----------|---------|
| `docker-compose.yml` | PostgreSQL 16 + MinIO |
| `seed.py` | Popula 50 customers (Postgres) e 200 orders (MinIO CSV) |
| `/seed` | Skill do Claude Code para rodar o seed |

**Fontes criadas:**
- `sources.customers` — PostgreSQL
- `s3://raw-data/orders/orders.csv` — MinIO

---

### Fase 2 — Spark ETL ✅

Job PySpark que lê as duas fontes e grava uma visão consolidada no DW.

| Componente | Detalhe |
|-----------|---------|
| `spark_job.py` | ETL: customers + orders → `dw.customer_360` |
| `download_jars.sh` | Baixa JARs (PostgreSQL JDBC, hadoop-aws, aws-sdk) |
| `jars/` | Diretório com os JARs do Spark |

**Tabela gerada:**

`dw.customer_360` — join de customers com agregações de pedidos (total, valor, status por tipo, última compra).

**Pré-requisito:** Java 17 (`brew install openjdk@17`).

---

### Fase 3 — OpenLineage ✅

Instrumentação automática do Spark com o listener OpenLineage. Os eventos são salvos no MinIO em formato NDJSON.

| Componente | Detalhe |
|-----------|---------|
| `jars/openlineage-spark_2.12-1.18.0.jar` | Listener automático do Spark |
| Transport | `file` → `ol_events.ndjson` (local) → upload para MinIO |
| Destino | `s3://raw-data/openlineage/customer_360_etl_{timestamp}.ndjson` |

Cada execução gera ~14 eventos cobrindo o ciclo completo das operações Spark.

---

### Fase 4 — Marquez ✅

Backend de lineage para visualização do grafo de dependências. Os eventos OpenLineage são enviados ao Marquez via API REST após cada job.

| Componente | Detalhe |
|-----------|---------|
| `docker-compose.yml` | Marquez API (`:5050`) + Marquez Web UI (`:3000`) |
| `config/marquez.yml` | Config do Marquez apontando para o Postgres existente |
| `spark_job.py` | `send_to_marquez()` — posta eventos via `/api/v1/lineage` |
| `email_job.py` | Segundo job: lê `customer_360` → grava `email_engagement` + emite lineage |

**Grafo de lineage registrado:**

```
sources.customers ──┐
                     ├──→ dw.customer_360 ──→ dw.email_engagement
orders.csv ─────────┘
```

**UIs disponíveis:**
- Marquez Web: http://localhost:3000
- MinIO Console: http://localhost:9001

---

### Fase 5 — Airflow 🔲 (não implementada)

Orquestração do pipeline completo com Apache Airflow, substituindo o `run.sh` por uma DAG agendável com retentativas e histórico de execuções.

**Planejado:**
- DAG `openlineage_pipeline` com 3 tasks em sequência: `seed → spark_job → email_job`
- Airflow com `LocalExecutor` usando o Postgres existente como backend de metadados
- UI do Airflow em `:8080`

Consulte `doc/fase-5-airflow.md` para o planejamento detalhado.

---

## Estrutura de arquivos

```
.
├── config/
│   └── marquez.yml          # Configuração do Marquez
├── doc/
│   ├── fase-1-catalog-basico.md
│   ├── fase-2-spark-etl.md
│   ├── fase-3-openlineage.md
│   ├── fase-4-marquez.md
│   └── fase-5-airflow.md    # Planejamento (não implementado)
├── jars/                    # JARs do Spark (gerados por download_jars.sh)
├── .claude/skills/
│   ├── seed/                # Skill /seed
│   └── run/                 # Skill /run
├── .env                     # Variáveis de ambiente (não commitado)
├── .env.example             # Template do .env
├── docker-compose.yml       # PostgreSQL, MinIO, Marquez
├── download_jars.sh         # Baixa JARs do Maven Central
├── email_job.py             # ETL: customer_360 → email_engagement
├── requirements.txt         # Dependências Python
├── run.sh                   # Script que executa o pipeline completo
├── seed.py                  # Popula as fontes com dados mockados
└── spark_job.py             # ETL: customers + orders → customer_360
```

---

## Como rodar

### Pré-requisitos

- Docker
- Python 3.12
- Java 17: `brew install openjdk@17`

### Primeira vez

```bash
# 1. Configurar variáveis de ambiente
cp .env.example .env

# 2. Baixar os JARs do Spark
bash download_jars.sh

# 3. Adicionar Java 17 ao PATH (adicione também ao ~/.zshrc)
export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
```

### Executar o pipeline

```bash
bash run.sh
```

O script verifica os containers (sobe se necessário), instala dependências e executa em sequência: seed → spark_job → email_job.

### Execuções individuais

```bash
# Apenas seed
.venv/bin/python seed.py

# Apenas ETL principal
.venv/bin/python spark_job.py

# Apenas ETL de email
.venv/bin/python email_job.py
```

---

## Serviços e portas

| Serviço | Porta | Credenciais |
|---------|-------|-------------|
| PostgreSQL | `5432` | `lineage` / `lineage` |
| MinIO API | `9000` | `minioadmin` / `minioadmin` |
| MinIO Console | `9001` | `minioadmin` / `minioadmin` |
| Marquez API | `5050` | — |
| Marquez UI | `3000` | — |

> A porta 5050 é usada para o Marquez porque o macOS reserva a 5000 para o AirPlay.

---

## Tecnologias

| Tecnologia | Versão | Papel |
|-----------|--------|-------|
| Apache Spark | 3.5.3 | Processamento ETL |
| OpenLineage | 1.18.0 | Captura de lineage |
| Marquez | latest | Backend e UI de lineage |
| PostgreSQL | 16 | Fonte de dados + DW + metadados |
| MinIO | latest | Data lake (S3-compatible) |
| Python | 3.12 | Scripts ETL e seed |
| Java | 17 | Runtime do Spark |
