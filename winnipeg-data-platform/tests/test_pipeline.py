"""End-to-end tests on a small dataset. Each test maps to a row in docs/break_it_log.md. Order matters (shared state)."""
import os
from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

from src.common import config, storage
from src.pipeline import bronze, purge, silver
from src.run_pipeline import init_sources, run_all, simulate_day
from src.sources import source_system


def tbl(spark, layer, name):
    return storage.read(spark, layer, name)


@pytest.fixture(scope="module")
def st(spark):
    init_sources(n_customers=300, n_orders=3000)
    run1 = run_all(spark)
    snap = {"run1": run1, "silver_orders_1": tbl(spark, "silver", "orders").count()}
    changes = simulate_day()
    snap["changes"], snap["now"] = changes, source_system.sim_now()
    snap["run2"] = run_all(spark)
    return snap


def test_full_load_builds_all_layers(spark, st):
    assert tbl(spark, "silver", "orders").count() > 2900
    fo, so = tbl(spark, "gold", "fact_orders"), tbl(spark, "silver", "orders")
    assert fo.count() == so.count()
    assert tbl(spark, "gold", "dim_date").count() > 1000
    assert tbl(spark, "gold", "fact_311_daily").count() >= 60


def test_bad_rows_are_quarantined_not_loaded(spark, st):
    q = tbl(spark, "ops", "quarantine_orders")
    assert q.count() > 0
    rules = {r[0] for r in q.select(F.explode("_failed_rules")).distinct().collect()}
    assert rules & {"amount_in_range", "customer_exists", "customer_id_not_null"}
    assert tbl(spark, "silver", "orders").filter("order_total < 0").count() == 0


def test_all_reconciliations_passed_and_no_failures(spark, st):
    rec = tbl(spark, "ops", "reconciliation_log")
    assert rec.count() > 0 and rec.filter("NOT passed").count() == 0
    assert tbl(spark, "ops", "run_log").filter("status = 'FAILED'").count() == 0


def test_incremental_load_extracts_only_changed_rows(spark, st):
    c = st["changes"]
    rows = (tbl(spark, "ops", "run_log").filter((F.col("run_id") == st["run2"]) & (F.col("task") == "bronze_orders"))
            .first().rows_in)
    assert rows == c["updated"] + c["deleted"] + c["new_orders"]


def test_source_deletes_and_updates_propagate_to_silver(spark, st):
    c, so = st["changes"], tbl(spark, "silver", "orders")
    assert so.filter(F.col("order_id").isin(c["deleted_ids"])).count() == 0
    refreshed = so.filter(F.col("order_id").isin(c["updated_ids"]) & (F.col("modified_at") >= F.lit(st["now"])))
    assert refreshed.count() >= 0.9 * len(c["updated_ids"])      # remainder are rows that failed DQ rules


def test_scd2_keeps_customer_history(spark, st):
    d = tbl(spark, "gold", "dim_customer")
    assert d.filter("is_current").groupBy("customer_id").count().filter("count > 1").count() == 0
    hist = d.groupBy("customer_id").count().filter("count > 1").count()
    assert hist >= 0.9 * len(st["changes"]["changed_customer_ids"])
    pair = (d.alias("o").join(d.alias("n"), "customer_id")
            .filter("o.is_current = false AND n.is_current = true"))
    assert pair.count() > 0 and pair.filter("o.effective_to != n.effective_from").count() == 0


def test_no_raw_pii_in_gold_and_analyst_view_masked(spark, st):
    for t in ("dim_customer", "fact_orders", "fact_311_daily", "dim_date"):
        assert not ({"email", "customer_name", "postal_code"} & set(tbl(spark, "gold", t).columns))
    masked = tbl(spark, "silver", "customers_analyst").select("email_masked").first()[0]
    assert masked.startswith("***@")


def test_duplicate_load_is_idempotent(spark, st):
    before = tbl(spark, "silver", "orders").count()
    bronze.reset_watermark(spark, "source_db", "orders")           # force the same rows to be extracted again
    rid = "dup-load"
    bronze.ingest_orders(spark, rid)
    silver.silver_orders(spark, rid)
    so = tbl(spark, "silver", "orders")
    assert so.count() == before and so.groupBy("order_id").count().filter("count > 1").count() == 0


def test_api_outage_retries_then_fails_loudly(spark, st):
    os.environ["WDP_FORCE_FAIL"] = "311"
    try:
        with pytest.raises(ConnectionError):
            bronze.ingest_311(spark, "outage-run")
    finally:
        del os.environ["WDP_FORCE_FAIL"]
    failed = tbl(spark, "ops", "run_log").filter("status='FAILED' AND task='bronze_311'").first()
    assert failed is not None and "simulated 311 API outage" in failed.error


def test_schema_drift_does_not_break_pipeline(spark, st):
    simulate_day(schema_drift=True)
    run_all(spark)
    assert "channel" in tbl(spark, "bronze", "orders").columns
    assert "channel" not in tbl(spark, "silver", "orders").columns


def test_retention_purge_removes_expired_rows(spark, st):
    assert tbl(spark, "bronze", "orders").count() > 0
    purge.purge(spark, "purge-run", as_of=datetime.utcnow() + timedelta(days=800))
    assert tbl(spark, "bronze", "orders").count() == 0
    assert config.ENV == "test"
