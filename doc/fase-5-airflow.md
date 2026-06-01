# Fase 5 — Airflow (Planejamento)

## Objetivo

Orquestrar o pipeline completo com o Apache Airflow, substituindo o `run.sh` por uma DAG que gerencia a sequência seed → spark_job → email_job com agendamento, retentativas automáticas e histórico de execuções.

---

## Visão geral da arquitetura

```
Airflow (DAG: openlineage_pipeline)
  │
  ├── Task 1: seed          → PostgreSQL (customers) + MinIO (orders.csv)
  │
  ├── Task 2: spark_job     → PostgreSQL DW (customer_360)
  │                              │ OpenLineage events
  │                              └──→ Marquez + MinIO
  │
  └── Task 3: email_job     → PostgreSQL DW (email_engagement)
                                   │ OpenLineage events
                                   └──→ Marquez + MinIO
```

---

## O que será feito

### 1. `docker-compose.yml` — novos serviços

#### `airflow-init`

Container auxiliar que inicializa o banco de metadados do Airflow (Flyway migrations) e cria o usuário admin. Executa uma única vez e encerra.

#### `airflow`

Servidor do Airflow com `LocalExecutor` (sem necessidade de Redis/Celery para este projeto).

| Porta host | Porta container | Uso |
|-----------|-----------------|-----|
| `8080` | `8080` | Web UI |

O Airflow precisará de um banco próprio — será criado como `airflow` no mesmo container Postgres existente, seguindo o padrão da Fase 4 (Marquez).

Variáveis de ambiente necessárias:
```
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://lineage:lineage@postgres:5432/airflow
AIRFLOW__CORE__LOAD_EXAMPLES=False
```

### 2. `dags/openlineage_pipeline.py`

DAG com as três tasks executadas em sequência, usando `BashOperator`:

```
seed_task >> spark_task >> email_task
```

| Task | Comando |
|------|---------|
| `seed` | `.venv/bin/python seed.py` |
| `spark_job` | `.venv/bin/python spark_job.py` |
| `email_job` | `.venv/bin/python email_job.py` |

Configurações da DAG:

| Parâmetro | Valor |
|-----------|-------|
| `schedule` | `@daily` (ou manual) |
| `retries` | `1` |
| `retry_delay` | `5 min` |
| `catchup` | `False` |

### 3. `.env` — novas variáveis

```
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin
```

---

## Decisões arquiteturais

| Decisão | Escolha | Motivo |
|---------|---------|--------|
| Executor | `LocalExecutor` | Sem overhead de Celery/Redis para um projeto de estudo |
| Backend de metadados | Postgres existente (banco `airflow`) | Reutiliza a infraestrutura já em uso |
| Como rodar os jobs | `BashOperator` | Os jobs já são scripts Python standalone; não requer `SparkSubmitOperator` nem cluster Spark |
| Imagem Airflow | `apache/airflow:2.10` | Versão LTS recente |
| Variáveis de ambiente nos jobs | Herdadas via `env_file` no docker-compose | Garante que `.env` funciona dentro do container Airflow |

---

## Pendências antes de implementar

- [ ] Definir agendamento da DAG (`@daily`, `@hourly`, manual)
- [ ] Decidir se o Airflow roda no mesmo container que os jobs ou chama o host via `DockerOperator`
- [ ] Avaliar se Java 17 precisa estar disponível dentro do container Airflow (para o PySpark)
- [ ] Confirmar se o volume com `jars/` será montado no container

---

## Próximas fases

| Fase | Objetivo |
|------|----------|
| **Fase 5** | ← Esta fase |
