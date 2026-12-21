"""Gold: star schema. dim_customer is SCD Type 2 (point-in-time joins from fact_orders)."""
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F

from src.common import config, storage  # noqa: E402
from src.common.reconcile import reconcile  # noqa: E402
from src.common.run_log import tracked  # noqa: E402
from src.common.spark_session import get_spark  # noqa: E402

FAR_PAST = datetime(1900, 1, 1)


@tracked("gold_dim_customer")
def dim_customer(spark, run_id):
    s = storage.read(spark, config.SILVER, "customers")
    src = (s.withColumn("postal_fsa", F.substring("postal_code", 1, 3))
            .withColumn("email_hash", F.sha2(F.concat(F.lit(config.SALT), F.lower("email")), 256))
            .withColumn("row_hash", F.md5(F.concat_ws("|", "city", "segment", "postal_fsa")))
            .select("customer_id", "city", "segment", "postal_fsa", "email_hash", "row_hash", "modified_at"))
    if not storage.exists(spark, config.GOLD, "dim_customer"):
        result = (src.withColumn("customer_sk", F.row_number().over(Window.orderBy("customer_id")).cast("long"))
                  .withColumn("effective_from", F.lit(FAR_PAST)).withColumn("effective_to", F.lit(None).cast("timestamp"))
                  .withColumn("is_current", F.lit(True)))
        n = src.count()
        storage.write(result, config.GOLD, "dim_customer", "overwrite")
        return n, n, 0
    t = storage.read(spark, config.GOLD, "dim_customer")
    cur = t.filter("is_current").select("customer_id", F.col("row_hash").alias("_t_hash"))
    j = src.join(cur, "customer_id", "left")
    changed = j.filter(F.col("_t_hash").isNotNull() & (F.col("row_hash") != F.col("_t_hash")))
    new = j.filter(F.col("_t_hash").isNull())
    ins = (changed.withColumn("effective_from", F.col("modified_at"))
           .unionByName(new.withColumn("effective_from", F.lit(FAR_PAST))).drop("_t_hash"))
    chg = changed.select("customer_id", F.col("modified_at").alias("_new_from"))
    closing = F.col("is_current") & F.col("_new_from").isNotNull()
    closed = (t.join(chg, "customer_id", "left")
               .withColumn("effective_to", F.when(closing, F.col("_new_from")).otherwise(F.col("effective_to")))
               .withColumn("is_current", F.when(closing, F.lit(False)).otherwise(F.col("is_current")))
               .drop("_new_from"))
    base = t.agg(F.max("customer_sk")).first()[0] or 0
    ins = (ins.withColumn("customer_sk", (F.row_number().over(Window.orderBy("customer_id")) + F.lit(base)).cast("long"))
              .withColumn("effective_to", F.lit(None).cast("timestamp")).withColumn("is_current", F.lit(True)))
    n_src, n_ins = src.count(), ins.count()          # count before overwrite: inputs read the table being replaced
    result = closed.unionByName(ins.select(*closed.columns))
    storage.write(result, config.GOLD, "dim_customer", "overwrite")
    return n_src, n_ins, 0


@tracked("gold_dim_date")
def dim_date(spark, run_id):
    d = (spark.sql("SELECT explode(sequence(DATE'2024-01-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS date_key")
         .withColumn("year", F.year("date_key")).withColumn("month", F.month("date_key"))
         .withColumn("quarter", F.quarter("date_key")).withColumn("day_of_week", F.date_format("date_key", "E")))
    storage.write(d, config.GOLD, "dim_date", "overwrite")
    return d.count(), d.count(), 0


@tracked("gold_fact_orders")
def fact_orders(spark, run_id):
    o = storage.read(spark, config.SILVER, "orders").select("order_id", "customer_id", "order_date", "order_total", "status")
    d = storage.read(spark, config.GOLD, "dim_customer").select(
        F.col("customer_id").alias("d_cid"), "customer_sk", "effective_from", "effective_to")
    cond = ((o.customer_id == d.d_cid) & (o.order_date >= d.effective_from)
            & (d.effective_to.isNull() | (o.order_date < d.effective_to)))
    f = (o.join(d, cond, "left")
          .select("order_id", "customer_sk", F.to_date("order_date").alias("order_date_key"), "order_total", "status"))
    storage.write(f, config.GOLD, "fact_orders", "overwrite")
    fo = storage.read(spark, config.GOLD, "fact_orders")
    reconcile(spark, run_id, "silver_vs_fact_orders_count", "silver.orders", "gold.fact_orders",
              o.count(), fo.count())
    reconcile(spark, run_id, "silver_vs_fact_orders_amount", "silver.orders", "gold.fact_orders",
              o.agg(F.sum("order_total")).first()[0] or 0, fo.agg(F.sum("order_total")).first()[0] or 0, tolerance=0.01)
    orphans = fo.filter("customer_sk IS NULL").count()
    assert orphans == 0, f"{orphans} fact rows without a customer dimension key"
    return o.count(), fo.count(), 0


@tracked("gold_fact_311_daily")
def fact_311(spark, run_id):
    r = (storage.read(spark, config.SILVER, "requests_311").groupBy("request_date")
         .agg(F.count("*").alias("request_count")))
    w = storage.read(spark, config.SILVER, "weather_daily").select(
        F.col("weather_date").alias("request_date"), "max_temp_c", "min_temp_c", "total_precip_mm")
    out = r.join(w, "request_date", "left")
    storage.write(out, config.GOLD, "fact_311_daily", "overwrite")
    return r.count(), out.count(), 0


def run(spark, run_id):
    dim_customer(spark, run_id)
    dim_date(spark, run_id)
    fact_orders(spark, run_id)
    fact_311(spark, run_id)


if __name__ == "__main__":
    spark = get_spark()
    run(spark, sys.argv[1])
