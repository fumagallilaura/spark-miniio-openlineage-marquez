"""
Email Engagement Job
Reads customer_360 from PostgreSQL DW and writes email_engagement to the same DW.
Emits OpenLineage events to Marquez + uploads NDJSON to MinIO.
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

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────

PG_HOST     = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT     = os.getenv("POSTGRES_PORT", "5432")
PG_USER     = os.getenv("POSTGRES_USER", "lineage")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "lineage")
PG_DW_DB    = os.getenv("POSTGRES_DW_DB", "dw")

MINIO_HOST       = os.getenv("MINIO_HOST", "localhost")
MINIO_PORT       = os.getenv("MINIO_PORT", "9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "raw-data")

OL_NAMESPACE    = os.getenv("OL_NAMESPACE", "openlineage-study")
OL_MARQUEZ_HOST = os.getenv("OL_MARQUEZ_HOST", "localhost")
OL_MARQUEZ_PORT = os.getenv("OL_MARQUEZ_PORT", "5000")
OL_EVENTS_FILE  = "ol_events_email.ndjson"

JDBC_DW    = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DW_DB}"
JDBC_PROPS = {
    "user":     PG_USER,
    "password": PG_PASSWORD,
    "driver":   "org.postgresql.Driver",
}

JARS = ",".join([
    "jars/postgresql-42.7.3.jar",
    "jars/openlineage-spark_2.12-1.18.0.jar",
])


# ── Setup ─────────────────────────────────────────────────────────────────────

def setup_table() -> None:
    print("→ Setting up email_engagement table...")
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DW_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS email_engagement (
            email        VARCHAR(120) PRIMARY KEY,
            total_orders INTEGER
        )
    """)
    conn.commit()
    cur.close()
    conn.close()
    print("  ✓ email_engagement table ready.")


# ── Spark ─────────────────────────────────────────────────────────────────────

def build_spark() -> SparkSession:
    if os.path.exists(OL_EVENTS_FILE):
        os.remove(OL_EVENTS_FILE)

    return (
        SparkSession.builder
        .appName("email_engagement_etl")
        .master("local[*]")
        .config("spark.jars", JARS)
        .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
        .config("spark.openlineage.transport.type", "file")
        .config("spark.openlineage.transport.location", OL_EVENTS_FILE)
        .config("spark.openlineage.namespace", OL_NAMESPACE)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


# ── ETL ───────────────────────────────────────────────────────────────────────

def run_etl(spark: SparkSession) -> None:
    print("→ Reading customer_360 from DW...")
    customer_360 = spark.read.jdbc(
        url=JDBC_DW,
        table="customer_360",
        properties=JDBC_PROPS,
    )

    print("→ Building email_engagement...")
    email_engagement = customer_360.select("email", "total_orders")

    print("→ Writing email_engagement to DW...")
    (
        email_engagement.write
        .option("truncate", "true")
        .jdbc(
            url=JDBC_DW,
            table="email_engagement",
            mode="overwrite",
            properties=JDBC_PROPS,
        )
    )
    print(f"  ✓ {email_engagement.count()} rows written to {PG_DW_DB}.email_engagement.")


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
        print("  ⚠ No events file found, skipping upload.")
        return

    print("→ Uploading OpenLineage events to MinIO...")
    client = Minio(
        f"{MINIO_HOST}:{MINIO_PORT}",
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False,
    )

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    object_name = f"openlineage/email_engagement_etl_{timestamp}.ndjson"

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
    print("\n=== Email Engagement ETL + OpenLineage → Marquez + MinIO ===\n")
    setup_table()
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
