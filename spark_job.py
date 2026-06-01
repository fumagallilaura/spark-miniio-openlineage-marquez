"""
Phase 3 — Spark ETL + OpenLineage
Reads customers (PostgreSQL) + orders (MinIO/S3), writes customer_360 to PostgreSQL DW,
and emits OpenLineage events saved to MinIO.
"""

import io
import json
import os
import urllib.request
from datetime import datetime

import psycopg2
from dotenv import load_dotenv
from minio import Minio
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

PG_HOST     = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT     = os.getenv("POSTGRES_PORT", "5432")
PG_USER     = os.getenv("POSTGRES_USER", "lineage")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "lineage")
PG_DB       = os.getenv("POSTGRES_DB", "sources")
PG_DW_DB    = os.getenv("POSTGRES_DW_DB", "dw")

MINIO_HOST       = os.getenv("MINIO_HOST", "localhost")
MINIO_PORT       = os.getenv("MINIO_PORT", "9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "raw-data")

OL_NAMESPACE    = os.getenv("OL_NAMESPACE", "openlineage-study")
OL_MARQUEZ_HOST = os.getenv("OL_MARQUEZ_HOST", "localhost")
OL_MARQUEZ_PORT = os.getenv("OL_MARQUEZ_PORT", "5000")
OL_EVENTS_FILE  = "ol_events.ndjson"

JDBC_SOURCES = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_DW      = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DW_DB}"
JDBC_PROPS   = {
    "user":     PG_USER,
    "password": PG_PASSWORD,
    "driver":   "org.postgresql.Driver",
}

JARS = ",".join([
    "jars/postgresql-42.7.3.jar",
    "jars/hadoop-aws-3.3.4.jar",
    "jars/aws-java-sdk-bundle-1.12.262.jar",
    "jars/openlineage-spark_2.12-1.18.0.jar",
])


# ── Setup DW ──────────────────────────────────────────────────────────────────

def setup_dw() -> None:
    print("→ Setting up DW database...")

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (PG_DW_DB,))
    if not cur.fetchone():
        print(f"  Creating database '{PG_DW_DB}'...")
        cur.execute(f'CREATE DATABASE "{PG_DW_DB}"')
    cur.close()
    conn.close()

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DW_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS customer_360 (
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
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("  ✓ customer_360 table ready.")


# ── Spark ─────────────────────────────────────────────────────────────────────

def build_spark() -> SparkSession:
    # Clear previous events file so each run produces a fresh one
    if os.path.exists(OL_EVENTS_FILE):
        os.remove(OL_EVENTS_FILE)

    return (
        SparkSession.builder
        .appName("customer_360_etl")
        .master("local[*]")
        .config("spark.jars", JARS)
        # S3A / MinIO
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{MINIO_HOST}:{MINIO_PORT}")
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # OpenLineage listener — grava localmente; após o job envia ao Marquez e MinIO
        .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
        .config("spark.openlineage.transport.type", "file")
        .config("spark.openlineage.transport.location", OL_EVENTS_FILE)
        .config("spark.openlineage.namespace", OL_NAMESPACE)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


# ── ETL ───────────────────────────────────────────────────────────────────────

def run_etl(spark: SparkSession) -> None:
    print("→ Reading customers from PostgreSQL...")
    customers = spark.read.jdbc(
        url=JDBC_SOURCES,
        table="customers",
        properties=JDBC_PROPS,
    )

    print("→ Reading orders from MinIO...")
    orders = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(f"s3a://{MINIO_BUCKET}/orders/orders.csv")
    )

    print("→ Aggregating orders per customer...")
    agg = orders.groupBy("customer_id").agg(
        F.count("id").alias("total_orders"),
        F.sum(F.when(F.col("status") == "completed", 1).otherwise(0)).alias("completed"),
        F.sum(F.when(F.col("status") == "pending",   1).otherwise(0)).alias("pending"),
        F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).alias("cancelled"),
        F.round(F.sum("amount"), 2).alias("total_amount"),
        F.round(F.avg("amount"), 2).alias("avg_amount"),
        F.max("order_date").alias("last_order_date"),
    )

    print("→ Joining customers + orders...")
    customer_360 = (
        customers
        .join(agg, customers["id"] == agg["customer_id"], "left")
        .select(
            customers["id"].alias("customer_id"),
            customers["name"],
            customers["email"],
            customers["country"],
            customers["created_at"].alias("customer_since"),
            F.coalesce(agg["total_orders"], F.lit(0)).alias("total_orders"),
            F.coalesce(agg["completed"],    F.lit(0)).alias("completed"),
            F.coalesce(agg["pending"],      F.lit(0)).alias("pending"),
            F.coalesce(agg["cancelled"],    F.lit(0)).alias("cancelled"),
            F.coalesce(agg["total_amount"], F.lit(0.0)).alias("total_amount"),
            F.coalesce(agg["avg_amount"],   F.lit(0.0)).alias("avg_amount"),
            agg["last_order_date"],
        )
    )

    print("→ Writing customer_360 to DW...")
    (
        customer_360.write
        .option("truncate", "true")
        .jdbc(
            url=JDBC_DW,
            table="customer_360",
            mode="overwrite",
            properties=JDBC_PROPS,
        )
    )
    count = customer_360.count()
    print(f"  ✓ {count} rows written to {PG_DW_DB}.customer_360.")


# ── OpenLineage events → Marquez ─────────────────────────────────────────────

def send_to_marquez() -> None:
    if not os.path.exists(OL_EVENTS_FILE):
        print("  ⚠ No events file found, skipping Marquez.")
        return

    print("→ Sending OpenLineage events to Marquez...")
    url = f"http://{OL_MARQUEZ_HOST}:{OL_MARQUEZ_PORT}/api/v1/lineage"

    with open(OL_EVENTS_FILE) as f:
        events = [json.loads(line) for line in f if line.strip()]

    sent = 0
    for event in events:
        data = json.dumps(event).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req) as resp:
                resp.read()
            sent += 1
        except Exception as e:
            print(f"  ⚠ Failed to send event: {e}")

    print(f"  ✓ {sent}/{len(events)} events sent to Marquez ({url})")


# ── OpenLineage events → MinIO ────────────────────────────────────────────────

def upload_events() -> None:
    if not os.path.exists(OL_EVENTS_FILE):
        print("  ⚠ No OpenLineage events file found, skipping upload.")
        return

    print("→ Uploading OpenLineage events to MinIO...")
    client = Minio(
        f"{MINIO_HOST}:{MINIO_PORT}",
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,
    )

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    object_name = f"openlineage/customer_360_etl_{timestamp}.ndjson"

    with open(OL_EVENTS_FILE, "rb") as f:
        data = f.read()

    client.put_object(
        MINIO_BUCKET,
        object_name,
        io.BytesIO(data),
        length=len(data),
        content_type="application/x-ndjson",
    )
    os.remove(OL_EVENTS_FILE)
    print(f"  ✓ Events saved to s3://{MINIO_BUCKET}/{object_name}")


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    print("\n=== Phase 4 — customer_360 ETL + OpenLineage → Marquez + MinIO ===\n")
    setup_dw()
    spark = build_spark()
    try:
        run_etl(spark)
    finally:
        spark.stop()
    send_to_marquez()
    upload_events()
    print("\n✓ ETL completed successfully.\n")


if __name__ == "__main__":
    main()
