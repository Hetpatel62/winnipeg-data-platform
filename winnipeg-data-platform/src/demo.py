"""One-command demo: python -m src.demo
Full load -> source changes -> incremental load -> simulated outage (alert + retry) -> recovery -> schema drift -> report."""
import json
import logging
import os
import time

from src import report
from src.common import config, storage
from src.common.spark_session import get_spark
from src.run_pipeline import init_sources, reset, run_all, simulate_day

log = logging.getLogger("wdp")


def _banner(msg):
    print(f"\n{'=' * 8} {msg} {'=' * 8}")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    reset()
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    _banner("1. Initial FULL load (2,000 customers, 20,000 orders, 3 sources)")
    init_sources()
    t = time.time()
    run_all(spark)
    full = time.time() - t

    _banner("2. A day of source changes -> INCREMENTAL load")
    s = simulate_day()
    log.info("source changes: %s", {k: v for k, v in s.items() if not k.endswith("ids")})
    t = time.time()
    run_all(spark)
    inc = time.time() - t

    _banner("3. Simulated 311 API outage: retries, FAILED run logged, alert raised")
    simulate_day()
    os.environ["WDP_FORCE_FAIL"] = "311"
    try:
        run_all(spark)
    except ConnectionError:
        log.info("pipeline stopped as designed; failure is in ops.run_log")
    del os.environ["WDP_FORCE_FAIL"]

    _banner("4. Recovery: re-run is idempotent and picks up where it left off")
    run_all(spark)

    _banner("5. Schema drift: source adds a column")
    simulate_day(schema_drift=True)
    run_all(spark)
    log.info("bronze.orders now has columns: %s", storage.read(spark, config.BRONZE, "orders").columns)

    _banner("6. Results")
    rl = storage.read(spark, config.OPS, "run_log")
    print("Failed tasks logged:", rl.filter("status='FAILED'").count())
    print(f"Full load: {full:.1f}s | incremental load: {inc:.1f}s")
    bo = rl.filter("task='bronze_orders' AND status='SUCCESS'").orderBy("started_at").select("rows_in").collect()
    print("Orders extracted per run (full, then incremental):", [r.rows_in for r in bo])
    report.build(spark)
    metrics = {"full_load_seconds": round(full, 1), "incremental_load_seconds": round(inc, 1),
               "orders_extracted_per_run": [r.rows_in for r in bo], "failed_tasks_logged": rl.filter("status='FAILED'").count(),
               "reconciliation_checks": storage.read(spark, config.OPS, "reconciliation_log").count()}
    (config.REPORT_DIR / "metrics.json").write_text(json.dumps(metrics, indent=2))
    print("Metrics written to", config.REPORT_DIR / "metrics.json")
    spark.stop()


if __name__ == "__main__":
    main()
