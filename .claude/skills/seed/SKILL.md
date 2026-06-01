# Skill: seed

Populates all data sources (PostgreSQL + MinIO) with fresh mock data for the OpenLineage study project.

## When to invoke
When the user types `/seed` or asks to "popular as fontes", "resetar os dados", "seed", or similar.

## Steps

1. Check if the Docker containers are running:
   ```bash
   docker compose ps
   ```
   If `openlineage-postgres` or `openlineage-minio` are not running, start them first:
   ```bash
   docker compose up -d
   ```
   Wait ~5s for health checks to pass before proceeding.

2. Ensure Python dependencies are installed:
   ```bash
   pip install -r requirements.txt -q
   ```

3. Run the seed script:
   ```bash
   python seed.py
   ```

4. Confirm success by reporting:
   - How many customers were inserted in PostgreSQL
   - The MinIO path where orders.csv was uploaded (s3://raw-data/orders/orders.csv)

## Expected output
```
=== OpenLineage seed ===

→ Connecting to PostgreSQL...
  ✓ 50 customers inserted.
→ Connecting to MinIO...
  ✓ 200 orders uploaded to s3://raw-data/orders/orders.csv

✓ All sources seeded successfully.
```
