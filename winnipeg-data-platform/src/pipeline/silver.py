"""Silver: validate, quarantine bad rows, MERGE (upsert + delete) into clean tables."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F

from src.common import config, storage  # noqa: E402
from src.common.dq import duplicate_keys, quarantine, split_valid  # noqa: E402
from src.common.reconcile import reconcile  # noqa: E402
from src.common.run_log import tracked  # noqa: E402
from src.common.spark_session import get_spark  # noqa: E402
from src.pipeline.bronze import get_watermark, set_watermark  # noqa: E402

ORDER_COLS = ["order_id", "customer_id", "order_date", "order_total", "status", "is_deleted", "modified_at"]


def merge_orders(spark, incoming):
    """Upsert incoming into silver.orders. Source soft-deletes remove the row; stale/late rows are ignored."""
    if not storage.exists(spark, config.SILVER, "orders"):
        storage.write(incoming.filter(~F.col("is_deleted")), config.SILVER, "orders", "overwrite")
        return
    if config.ON_DATABRICKS:
        from delta.tables import DeltaTable
        (DeltaTable.forName(spark, storage.fq(config.SILVER, "orders")).alias("t")
            .merge(incoming.alias("s"), "t.order_id = s.order_id")
            .whenMatchedDelete(condition="s.is_deleted = true")
            .whenMatchedUpdateAll(condition="s.modified_at > t.modified_at")
            .whenNotMatchedInsertAll(condition="s.is_deleted = false")
            .execute())
        return
    # Portable equivalent of the MERGE above (identical semantics), used for local runs.
    tgt = storage.read(spark, config.SILVER, "orders")
    deleted = incoming.filter("is_deleted").select("order_id")
    live = incoming.filter(~F.col("is_deleted"))
    joined = live.join(tgt.select("order_id", F.col("modified_at").alias("_t_mod")), "order_id", "left")
    apply_rows = joined.filter(F.col("_t_mod").isNull() | (F.col("modified_at") > F.col("_t_mod"))).drop("_t_mod")
    keep = tgt.join(deleted, "order_id", "left_anti").join(apply_rows.select("order_id"), "order_id", "left_anti")
    storage.write(keep.unionByName(apply_rows.select(*keep.columns)), config.SILVER, "orders", "overwrite")


@tracked("silver_customers")
def silver_customers(spark, run_id):
    b = storage.read(spark, config.BRONZE, "customers")
    n = b.count()
    p = F.regexp_replace(F.upper(F.trim(F.col("postal_code"))), " ", "")
    c = b.withColumn("_p", p).withColumn(
        "postal_code", F.when(F.col("_p").rlike(r"^[A-Z]\d[A-Z]\d[A-Z]\d$"),
                              F.concat(F.substring("_p", 1, 3), F.lit(" "), F.substring("_p", 4, 3))))
    good, bad = split_valid(c.drop("_p"), {
        "customer_id_not_null": "customer_id IS NOT NULL",
        "email_valid": r"email RLIKE '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$'"})
    rej = quarantine(spark, bad, "customers", "overwrite")
    out = good.drop("_ingested_at")
    storage.write(out, config.SILVER, "customers", "overwrite")
    assert duplicate_keys(out, ["customer_id"]) == 0, "duplicate customer_id in silver"
    reconcile(spark, run_id, "customers_bronze_vs_silver_plus_quarantine", "bronze.customers",
              "silver.customers+quarantine", n, out.count() + rej)
    return n, out.count(), rej


@tracked("silver_orders")
def silver_orders(spark, run_id):
    if not storage.exists(spark, config.BRONZE, "orders"):
        return 0, 0, 0
    # Process every bronze row not yet merged (silver watermark), not just this run's rows:
    # if an earlier run failed after bronze succeeded, the next run still picks those rows up.
    wm = get_watermark(spark, "silver", "orders")
    b = storage.read(spark, config.BRONZE, "orders").withColumn("_ing", F.col("_ingested_at").cast("double"))
    if wm:
        b = b.filter(F.col("_ing") > float(wm))
    new_wm = b.agg(F.max("_ing")).first()[0]
    if new_wm is None:
        return 0, 0, 0
    # newest version per key within the batch: handles duplicate extracts and multiple changes
    w = Window.partitionBy("order_id").orderBy(F.col("modified_at").desc(), F.col("_ingested_at").desc())
    latest = (b.select(*ORDER_COLS, "_ingested_at").withColumn("_rn", F.row_number().over(w))
              .filter("_rn = 1").drop("_rn", "_ingested_at"))
    n = latest.count()
    custs = storage.read(spark, config.SILVER, "customers").select("customer_id").withColumn("_c", F.lit(True))
    flagged = latest.join(custs, "customer_id", "left")
    good, bad = split_valid(flagged, {
        "order_id_not_null": "order_id IS NOT NULL",
        "customer_id_not_null": "customer_id IS NOT NULL",
        "customer_exists": "_c = true OR is_deleted = true",
        "amount_in_range": "order_total BETWEEN 0 AND 100000 OR is_deleted = true",
        "date_not_future": "order_date <= current_timestamp()"})
    good = good.drop("_c")
    rej = quarantine(spark, bad.drop("_c"), "orders")
    good = good.localCheckpoint(eager=True)
    merge_orders(spark, good)
    set_watermark(spark, "silver", "orders", repr(new_wm))     # advance only after a successful merge
    tgt = storage.read(spark, config.SILVER, "orders")
    assert duplicate_keys(tgt, ["order_id"]) == 0, "duplicate order_id in silver"
    reconcile(spark, run_id, "orders_batch_vs_silver_plus_quarantine", "bronze.orders(batch)",
              "merge input+quarantine", n, good.count() + rej)
    return n, good.count(), rej


@tracked("silver_311_weather")
def silver_311_weather(spark, run_id):
    rej = 0
    r = storage.read(spark, config.BRONZE, "requests_311")
    w = Window.partitionBy("service_request_id").orderBy(F.col("_ingested_at").desc())
    r = (r.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
         .withColumn("created_ts", F.to_timestamp("date_created"))
         .withColumn("request_date", F.to_date("created_ts")))
    n = r.count()
    good, bad = split_valid(r, {"created_ts_not_null": "created_ts IS NOT NULL"})
    rej += quarantine(spark, bad, "requests_311", "overwrite")
    storage.write(good.drop("_run_id", "_ingested_at"), config.SILVER, "requests_311", "overwrite")
    wx = storage.read(spark, config.BRONZE, "weather_daily")
    wx = (wx.withColumn("weather_date", F.to_date("Date/Time"))
            .withColumn("max_temp_c", F.col("Max Temp (°C)").cast("double"))
            .withColumn("min_temp_c", F.col("Min Temp (°C)").cast("double"))
            .withColumn("total_precip_mm", F.col("Total Precip (mm)").cast("double"))
            .dropDuplicates(["weather_date"])
            .select("weather_date", "max_temp_c", "min_temp_c", "total_precip_mm"))
    nw = wx.count()
    wgood, wbad = split_valid(wx, {"temp_in_range": "max_temp_c BETWEEN -60 AND 50"})
    rej += quarantine(spark, wbad, "weather", "overwrite")
    storage.write(wgood, config.SILVER, "weather_daily", "overwrite")
    return n + nw, good.count() + wgood.count(), rej


def run(spark, run_id):
    silver_customers(spark, run_id)
    silver_orders(spark, run_id)
    silver_311_weather(spark, run_id)


if __name__ == "__main__":
    spark = get_spark()
    run(spark, sys.argv[1])
