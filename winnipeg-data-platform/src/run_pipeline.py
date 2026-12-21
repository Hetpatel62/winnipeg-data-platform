"""Orchestrator: python -m src.run_pipeline [--init|--changes|--purge|--reset|--report]"""
import argparse
import logging
import shutil
import uuid

from src import governance
from src.common import config, storage
from src.common.spark_session import get_spark
from src.pipeline import bronze, gold, purge, silver
from src.sources import source_system, weather

log = logging.getLogger("wdp")


def reset():
    for p in (config.WAREHOUSE, config.DATA_DIR):
        shutil.rmtree(p, ignore_errors=True)


def init_sources(n_customers=2000, n_orders=20000):
    source_system.init(n_customers, n_orders)
    weather.write_weather_csv(source_system.sim_now().date())


def simulate_day(schema_drift=False, new_orders=300):
    summary = source_system.apply_changes(new_orders=new_orders, schema_drift=schema_drift)
    weather.write_weather_csv(source_system.sim_now().date())
    return summary


def run_all(spark, run_id=None):
    run_id = run_id or str(uuid.uuid4())
    storage.ensure_schemas(spark)
    bronze.run(spark, run_id)
    silver.run(spark, run_id)
    gold.run(spark, run_id)
    governance.governance_checks(spark, run_id)
    return run_id


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--reset", action="store_true", help="delete warehouse and simulated source data")
    ap.add_argument("--init", action="store_true", help="create simulated source systems")
    ap.add_argument("--changes", action="store_true", help="apply one day of source changes")
    ap.add_argument("--schema-drift", action="store_true", help="with --changes: add a new source column")
    ap.add_argument("--purge", action="store_true", help="run retention purge")
    ap.add_argument("--report", action="store_true", help="build reports/summary.html")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    if a.reset:
        reset()
    if a.init:
        init_sources()
    if a.changes:
        log.info("source changes: %s", {k: v for k, v in simulate_day(a.schema_drift).items() if not k.endswith("ids")})
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    if a.purge:
        purge.purge(spark, str(uuid.uuid4()))
    elif a.report:
        from src import report
        report.build(spark)
    elif not (a.reset or a.init or a.changes):
        run_all(spark)
    elif a.changes:
        run_all(spark)


if __name__ == "__main__":
    main()
