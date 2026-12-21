"""Retention purge. Policy documented in docs/retention_policy.md."""
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402

from src.common import config, storage  # noqa: E402
from src.common.run_log import tracked  # noqa: E402
from src.common.spark_session import get_spark  # noqa: E402

POLICY = [  # (layer, table, timestamp column, retention days)
    (config.BRONZE, "orders", "_ingested_at", 365),
    (config.BRONZE, "requests_311", "_ingested_at", 730),
    (config.OPS, "run_log", "ended_at", 180),
    (config.OPS, "quarantine_orders", "_quarantined_at", 90),
]


@tracked("retention_purge")
def purge(spark, run_id, as_of=None):
    as_of = as_of or datetime.utcnow()
    removed = 0
    for layer, table, col, days in POLICY:
        if not storage.exists(spark, layer, table):
            continue
        cutoff = as_of - timedelta(days=days)
        df = storage.read(spark, layer, table)
        before = df.count()
        if config.ON_DATABRICKS:
            spark.sql(f"DELETE FROM {storage.fq(layer, table)} WHERE {col} < TIMESTAMP'{cutoff}'")
            after = spark.table(storage.fq(layer, table)).count()
        else:
            keep = df.filter(F.col(col) >= F.lit(cutoff))
            storage.write(keep, layer, table, "overwrite")
            after = storage.read(spark, layer, table).count()
        removed += before - after
    return removed, removed, 0


if __name__ == "__main__":
    purge(get_spark(), sys.argv[1] if len(sys.argv) > 1 else str(uuid.uuid4()))
