"""Bronze: raw, append-only ingestion of 3 sources. Orders are incremental (watermark)."""
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.common import config, storage  # noqa: E402
from src.common.run_log import retry, tracked  # noqa: E402
from src.common.spark_session import get_spark  # noqa: E402
from src.sources import open311, source_system  # noqa: E402

WM_SCHEMA = "source string, table_name string, last_value string"


def get_watermark(spark, source, table):
    if not storage.exists(spark, config.OPS, "watermark"):
        return None
    r = storage.read(spark, config.OPS, "watermark").filter(
        (F.col("source") == source) & (F.col("table_name") == table)).first()
    return r.last_value if r else None


def set_watermark(spark, source, table, value):
    if value is None:
        return
    new = spark.createDataFrame([(source, table, str(value))], WM_SCHEMA)
    if storage.exists(spark, config.OPS, "watermark"):
        old = storage.read(spark, config.OPS, "watermark").filter(
            ~((F.col("source") == source) & (F.col("table_name") == table)))
        new = old.unionByName(new)
    storage.write(new, config.OPS, "watermark", "overwrite")


def reset_watermark(spark, source, table):
    if storage.exists(spark, config.OPS, "watermark"):
        old = storage.read(spark, config.OPS, "watermark").filter(
            ~((F.col("source") == source) & (F.col("table_name") == table)))
        storage.write(old, config.OPS, "watermark", "overwrite")


@tracked("bronze_orders")
def ingest_orders(spark, run_id):
    wm = get_watermark(spark, "source_db", "orders")
    df, mx = source_system.read_source(spark, "orders", since=wm)
    n = df.count()
    if n:
        out = df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_run_id", F.lit(run_id))
        storage.write(out, config.BRONZE, "orders", "append")
        set_watermark(spark, "source_db", "orders", mx)
    return n, n, 0


@tracked("bronze_customers")
def ingest_customers(spark, run_id):
    df, _ = source_system.read_source(spark, "customers")        # small table: full snapshot
    n = df.count()
    storage.write(df.withColumn("_ingested_at", F.current_timestamp()), config.BRONZE, "customers", "overwrite")
    return n, n, 0


@retry(times=3)
def _fetch_311(since):
    return open311.fetch_since(since)


@tracked("bronze_311")
def ingest_311(spark, run_id):
    wm = get_watermark(spark, "open_data", "311")
    rows = _fetch_311(wm)
    if rows:
        schema = "service_request_id string, date_created string, service_area string, status string"
        df = spark.createDataFrame([(r.get("service_request_id"), r.get("date_created"), r.get("service_area"),
                                     r.get("status")) for r in rows], schema)
        storage.write(df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_run_id", F.lit(run_id)),
                      config.BRONZE, "requests_311", "append")
        set_watermark(spark, "open_data", "311", max((r["date_created"] for r in rows if r.get("date_created")), default=wm))
    return len(rows), len(rows), 0


@tracked("bronze_weather")
def ingest_weather(spark, run_id):
    folder = config.LANDING / "weather"
    if not folder.exists() and not config.ON_DATABRICKS:
        raise FileNotFoundError(f"No weather files in {folder}")
    path = str(folder) if not config.ON_DATABRICKS else f"/Volumes/{config.CATALOG}/bronze/landing/weather/"
    df = spark.read.option("header", True).csv(path)
    n = df.count()
    storage.write(df.withColumn("_ingested_at", F.current_timestamp()), config.BRONZE, "weather_daily", "overwrite")
    return n, n, 0


def run(spark, run_id):
    ingest_orders(spark, run_id)
    ingest_customers(spark, run_id)
    ingest_311(spark, run_id)
    ingest_weather(spark, run_id)


if __name__ == "__main__":
    spark = get_spark()
    storage.ensure_schemas(spark)
    run(spark, sys.argv[1] if len(sys.argv) > 1 else str(uuid.uuid4()))
