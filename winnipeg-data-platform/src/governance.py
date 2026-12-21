"""Governance checks: PII classification registry, analyst-safe masked view, 'no raw PII in gold' enforcement.
On Databricks the equivalent controls (tags, column masks, grants) are in sql/governance.sql."""
from pyspark.sql import functions as F

from src.common import config, storage
from src.common.run_log import tracked

CLASSIFICATION = {
    ("silver", "customers", "customer_name"): "Confidential/PII",
    ("silver", "customers", "email"): "Confidential/PII",
    ("silver", "customers", "postal_code"): "Confidential/PII",
    ("gold", "dim_customer", "email_hash"): "Internal",
    ("gold", "dim_customer", "postal_fsa"): "Internal",
    ("gold", "fact_orders", "order_total"): "Internal",
    ("gold", "fact_311_daily", "request_count"): "Public",
}
PII_COLUMNS = {"customer_name", "email", "postal_code"}


@tracked("governance_checks")
def governance_checks(spark, run_id):
    cust = storage.read(spark, config.SILVER, "customers")
    analyst = cust.select(
        "customer_id",
        F.regexp_replace("email", r"^[^@]+", "***").alias("email_masked"),   # ***@example.com
        F.substring("postal_code", 1, 3).alias("postal_fsa"), "city", "segment")
    storage.write(analyst, config.SILVER, "customers_analyst", "overwrite")
    leaked = []
    for table in ("dim_customer", "dim_date", "fact_orders", "fact_311_daily"):
        leaked += [f"gold.{table}.{c}" for c in storage.read(spark, config.GOLD, table).columns if c in PII_COLUMNS]
    assert not leaked, f"Raw PII columns found in gold: {leaked}"
    return len(CLASSIFICATION), len(CLASSIFICATION), 0


if __name__ == "__main__":
    import sys

    from src.common.spark_session import get_spark
    governance_checks(get_spark(), sys.argv[1] if len(sys.argv) > 1 else "manual")
