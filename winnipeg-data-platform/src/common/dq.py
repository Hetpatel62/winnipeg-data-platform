"""Data-quality rules. Failing rows are quarantined with the names of the rules they broke."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import config, storage


def split_valid(df: DataFrame, rules: dict):
    """rules: {rule_name: SQL expression that must be TRUE for a valid row}. Returns (good, bad)."""
    failed = F.array(*[F.when(~F.coalesce(F.expr(e), F.lit(False)), F.lit(n)) for n, e in rules.items()])
    flagged = df.withColumn("_failed_rules", F.filter(failed, lambda x: x.isNotNull()))
    good = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
    bad = flagged.filter(F.size("_failed_rules") > 0).withColumn("_quarantined_at", F.current_timestamp())
    return good, bad


def quarantine(spark, bad: DataFrame, name: str, mode: str = "append") -> int:
    """mode='append' for incremental batches; 'overwrite' for tables that are fully recomputed each run."""
    n = bad.count()
    if n:
        storage.write(bad, config.OPS, f"quarantine_{name}", mode)
    elif mode == "overwrite" and storage.exists(spark, config.OPS, f"quarantine_{name}"):
        storage.write(bad, config.OPS, f"quarantine_{name}", "overwrite")
    return n


def duplicate_keys(df: DataFrame, keys: list) -> int:
    return df.groupBy(*keys).count().filter("count > 1").count()
