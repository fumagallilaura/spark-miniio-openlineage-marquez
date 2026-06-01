# Fase 1 — Catalog Básico

## Objetivo

Subir as fontes de dados iniciais do projeto de estudo de Data Lineage, populá-las com dados mockados e preparar a base para as próximas etapas (transformação com Spark, orquestração com Airflow, rastreamento com OpenLineage).

---

## Visão geral da arquitetura

```
Postgres (customers) ──┐
                        │
MinIO/S3 (orders.csv) ──┼──→ Spark Job ───→ PostgreSQL DW
                        │
CSV ────────────────────┘

Airflow
   ↓
OpenLineage
   ↓
Marquez UI
```

Nesta fase apenas as **fontes** foram criadas. As etapas à direita serão implementadas nas fases seguintes.

---

## O que foi feito

### 1. `docker-compose.yml`

Orquestra dois serviços locais:

| Serviço | Imagem | Porta | Credenciais |
|---------|--------|-------|-------------|
| `openlineage-postgres` | `postgres:16` | `5432` | user: `lineage` / pass: `lineage` / db: `sources` |
| `openlineage-minio` | `minio/minio:latest` | `9000` (API), `9001` (Console) | user: `minioadmin` / pass: `minioadmin` |

Ambos possuem `healthcheck` configurado e volumes persistentes (`postgres_data`, `minio_data`).

### 2. `seed.py`

Script Python que **limpa e recria** todas as fontes com dados mockados a cada execução. Usa:

- **Faker** (`pt_BR`) para gerar nomes, e-mails e países realistas
- **psycopg2** para interagir com o PostgreSQL
- **minio** SDK para upload no MinIO

#### PostgreSQL — tabela `customers`

```sql
CREATE TABLE customers (
    id         SERIAL PRIMARY KEY,
    name       VARCHAR(120) NOT NULL,
    email      VARCHAR(120) NOT NULL UNIQUE,
    country    VARCHAR(60)  NOT NULL,
    created_at TIMESTAMP    NOT NULL DEFAULT NOW()
)
```

Insere **50 clientes** mockados.

#### MinIO — `s3://raw-data/orders/orders.csv`

Cria o bucket `raw-data` (se não existir), limpa objetos anteriores e faz upload de um CSV com **200 pedidos** mockados.

Schema do CSV:

| Campo | Tipo | Descrição |
|-------|------|-----------|
| `id` | inteiro | identificador do pedido |
| `customer_id` | inteiro | FK para `customers.id` |
| `product` | string | nome do produto |
| `quantity` | inteiro | quantidade (1–5) |
| `amount` | decimal | valor total (R$) |
| `status` | string | `completed`, `pending` ou `cancelled` |
| `order_date` | datetime | data do pedido |

O `customer_id` referencia os IDs da tabela `customers`, simulando a relação entre as duas fontes que o Spark consumirá na Fase 2.

### 3. `requirements.txt`

```
psycopg2-binary==2.9.10
minio==7.2.15
faker==37.3.0
```

### 4. Skill `/seed`

Skill do Claude Code em `.claude/skills/seed/SKILL.md`.

Ao digitar `/seed` no Claude Code, ele:
1. Verifica se os containers estão rodando (sobe com `docker compose up -d` se necessário)
2. Instala as dependências Python
3. Executa `seed.py`
4. Reporta o resultado

---

## Como executar manualmente

```bash
# 1. Subir os serviços
docker compose up -d

# 2. Instalar dependências
pip install -r requirements.txt

# 3. Popular as fontes
python seed.py
```

Ou simplesmente `/seed` no Claude Code.

---

## Verificação

**PostgreSQL:**
```bash
psql -h localhost -U lineage -d sources -c "SELECT count(*) FROM customers;"
```

**MinIO Console:** acesse http://localhost:9001 com `minioadmin` / `minioadmin` e navegue até `raw-data/orders/orders.csv`.

---

## Próximas fases

| Fase | Objetivo |
|------|----------|
| **Fase 2** | Spark Job que lê `customers` (Postgres) + `orders.csv` (MinIO) e grava no PostgreSQL DW |
| **Fase 3** | Airflow orquestrando o Spark Job com emissão de eventos OpenLineage |
| **Fase 4** | Marquez como backend de lineage e visualização do grafo de dependências |
