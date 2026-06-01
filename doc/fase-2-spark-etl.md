# Fase 2 — Spark ETL

## Objetivo

Criar um job PySpark que lê as fontes criadas na Fase 1 (PostgreSQL + MinIO), as combina e grava uma visão consolidada `customer_360` num banco DW no mesmo PostgreSQL.

---

## Visão geral da arquitetura

```
Postgres (customers) ──┐
                        │
MinIO/S3 (orders.csv) ──┼──→ Spark Job ───→ PostgreSQL DW (customer_360)
                        │
CSV ────────────────────┘

Airflow                          ← Fase 3
   ↓
OpenLineage                      ← Fase 3
   ↓
Marquez UI                       ← Fase 4
```

Nesta fase o **Spark Job** foi implementado em modo local (`local[*]`), sem cluster.

---

## O que foi feito

### 1. `spark_job.py`

Job PySpark com três etapas:

#### Leitura

| Fonte | Protocolo | Detalhe |
|-------|-----------|---------|
| `customers` | JDBC | PostgreSQL → banco `sources` |
| `orders.csv` | S3A | MinIO → `s3a://raw-data/orders/orders.csv` |

#### Transformação

Join entre `customers` e `orders` com agregações por cliente:

| Campo | Descrição |
|-------|-----------|
| `total_orders` | Total de pedidos |
| `completed` | Pedidos com status `completed` |
| `pending` | Pedidos com status `pending` |
| `cancelled` | Pedidos com status `cancelled` |
| `total_amount` | Soma dos valores |
| `avg_amount` | Média dos valores |
| `last_order_date` | Data do pedido mais recente |

Clientes sem pedidos recebem zeros (left join + `coalesce`).

#### Escrita

JDBC para o banco `dw` no mesmo container PostgreSQL, tabela `customer_360`, modo `overwrite` com `truncate=true` (preserva o schema).

#### Schema da tabela `customer_360`

```sql
CREATE TABLE customer_360 (
    customer_id     INTEGER PRIMARY KEY,
    name            VARCHAR(120),
    email           VARCHAR(120),
    country         VARCHAR(60),
    customer_since  TIMESTAMP,
    total_orders    INTEGER,
    completed       INTEGER,
    pending         INTEGER,
    cancelled       INTEGER,
    total_amount    DECIMAL(12,2),
    avg_amount      DECIMAL(10,2),
    last_order_date TIMESTAMP
)
```

O banco `dw` e a tabela são criados automaticamente pelo job se não existirem (via psycopg2 antes do Spark iniciar).

### 2. `download_jars.sh`

Baixa os JARs necessários para o Spark via Maven Central e os salva em `jars/`:

| JAR | Versão | Finalidade |
|-----|--------|-----------|
| `postgresql-*.jar` | 42.7.3 | Driver JDBC para PostgreSQL |
| `hadoop-aws-*.jar` | 3.3.4 | Integração S3A com MinIO |
| `aws-java-sdk-bundle-*.jar` | 1.12.262 | SDK AWS para o hadoop-aws |

### 3. `jars/`

Diretório que armazena os JARs. Não deve ser commitado (adicione ao `.gitignore`).

### 4. `requirements.txt`

Adicionado:

```
pyspark==3.5.3
```

### 5. `.env`

Adicionada a variável:

```
POSTGRES_DW_DB=dw
```

---

## Pré-requisitos

- **Java 17** instalado (necessário para o Spark):
  ```bash
  brew install openjdk@17
  ```
  Adicione ao `~/.zshrc`:
  ```bash
  export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
  ```

---

## Como executar

```bash
# 1. Baixar os JARs (apenas na primeira vez)
bash download_jars.sh

# 2. Garantir que os containers estão rodando
docker compose up -d

# 3. Executar o job
.venv/bin/python spark_job.py
```

---

## Saída esperada

```
=== Phase 2 — customer_360 ETL ===

→ Setting up DW database...
  ✓ customer_360 table ready.
→ Reading customers from PostgreSQL...
→ Reading orders from MinIO...
→ Aggregating orders per customer...
→ Joining customers + orders...
→ Writing customer_360 to DW...
  ✓ 50 rows written to dw.customer_360.

✓ ETL completed successfully.
```

## Verificação

```bash
docker exec openlineage-postgres psql -U lineage -d dw \
  -c "SELECT customer_id, name, total_orders, total_amount FROM customer_360 LIMIT 5;"
```

---

## Próximas fases

| Fase | Objetivo |
|------|----------|
| **Fase 3** | Airflow orquestrando o Spark Job com emissão de eventos OpenLineage |
| **Fase 4** | Marquez como backend de lineage e visualização do grafo de dependências |
