"""
Seed script for OpenLineage study project.
Clears and repopulates all data sources with fresh mock data.

Sources:
  - PostgreSQL: customers table
  - MinIO:      orders.csv (references customer IDs)
"""

import csv
import io
import os
import random
from datetime import datetime, timedelta

import psycopg2
from dotenv import load_dotenv
from faker import Faker
from minio import Minio
from minio.error import S3Error

load_dotenv()

POSTGRES_DSN = (
    f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
    f"port={os.getenv('POSTGRES_PORT', '5432')} "
    f"dbname={os.getenv('POSTGRES_DB', 'sources')} "
    f"user={os.getenv('POSTGRES_USER', 'lineage')} "
    f"password={os.getenv('POSTGRES_PASSWORD', 'lineage')}"
)
MINIO_ENDPOINT = f"{os.getenv('MINIO_HOST', 'localhost')}:{os.getenv('MINIO_PORT', '9000')}"
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "raw-data")
ORDERS_OBJECT = "orders/orders.csv"

NUM_CUSTOMERS = int(os.getenv("NUM_CUSTOMERS", "50"))
NUM_ORDERS = int(os.getenv("NUM_ORDERS", "200"))

fake = Faker("pt_BR")


# ── PostgreSQL ────────────────────────────────────────────────────────────────

def seed_postgres(customer_ids: list[int]) -> None:
    print("→ Connecting to PostgreSQL...")
    conn = psycopg2.connect(POSTGRES_DSN)
    cur = conn.cursor()

    print("  Dropping and recreating customers table...")
    cur.execute("DROP TABLE IF EXISTS customers CASCADE")
    cur.execute("""
        CREATE TABLE customers (
            id         SERIAL PRIMARY KEY,
            name       VARCHAR(120) NOT NULL,
            email      VARCHAR(120) NOT NULL UNIQUE,
            country    VARCHAR(60)  NOT NULL,
            created_at TIMESTAMP    NOT NULL DEFAULT NOW()
        )
    """)

    print(f"  Inserting {NUM_CUSTOMERS} mock customers...")
    rows = []
    for cid in customer_ids:
        created_at = fake.date_time_between(start_date="-2y", end_date="now")
        rows.append((
            cid,
            fake.name(),
            fake.unique.email(),
            fake.country(),
            created_at,
        ))

    cur.executemany(
        "INSERT INTO customers (id, name, email, country, created_at) VALUES (%s, %s, %s, %s, %s)",
        rows,
    )

    conn.commit()
    cur.close()
    conn.close()
    print(f"  ✓ {NUM_CUSTOMERS} customers inserted.")


# ── MinIO ─────────────────────────────────────────────────────────────────────

def seed_minio(customer_ids: list[int]) -> None:
    print("→ Connecting to MinIO...")
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,
    )

    if client.bucket_exists(MINIO_BUCKET):
        print(f"  Clearing existing objects in bucket '{MINIO_BUCKET}'...")
        objects = client.list_objects(MINIO_BUCKET, recursive=True)
        for obj in objects:
            client.remove_object(MINIO_BUCKET, obj.object_name)
    else:
        print(f"  Creating bucket '{MINIO_BUCKET}'...")
        client.make_bucket(MINIO_BUCKET)

    print(f"  Generating {NUM_ORDERS} mock orders...")
    products = [
        "Notebook", "Mouse", "Teclado", "Monitor", "Headset",
        "Webcam", "HD Externo", "Pendrive", "Cabo HDMI", "Hub USB",
    ]

    rows = []
    for i in range(1, NUM_ORDERS + 1):
        order_date = fake.date_time_between(start_date="-1y", end_date="now")
        rows.append({
            "id": i,
            "customer_id": random.choice(customer_ids),
            "product": random.choice(products),
            "quantity": random.randint(1, 5),
            "amount": round(random.uniform(29.90, 4999.90), 2),
            "status": random.choice(["completed", "pending", "cancelled"]),
            "order_date": order_date.strftime("%Y-%m-%d %H:%M:%S"),
        })

    buffer = io.StringIO()
    writer = csv.DictWriter(
        buffer,
        fieldnames=["id", "customer_id", "product", "quantity", "amount", "status", "order_date"],
    )
    writer.writeheader()
    writer.writerows(rows)

    csv_bytes = buffer.getvalue().encode("utf-8")
    client.put_object(
        MINIO_BUCKET,
        ORDERS_OBJECT,
        io.BytesIO(csv_bytes),
        length=len(csv_bytes),
        content_type="text/csv",
    )
    print(f"  ✓ {NUM_ORDERS} orders uploaded to s3://{MINIO_BUCKET}/{ORDERS_OBJECT}")


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    print("\n=== OpenLineage seed ===\n")
    customer_ids = list(range(1, NUM_CUSTOMERS + 1))
    seed_postgres(customer_ids)
    seed_minio(customer_ids)
    print("\n✓ All sources seeded successfully.\n")


if __name__ == "__main__":
    main()
