"""Reconciliation checks, logged to ops.reconciliation_log. Raises when a check fails."""
from datetime import datetime, timezone

from . import config, storage

SCHEMA = ("run_id string, env string, check_name string, source string, target string, "
          "source_value double, target_value double, passed boolean, checked_at timestamp")


def reconcile(spark, run_id, check, source, target, src_value, tgt_value, tolerance=0.0):
    ok = abs(float(src_value) - float(tgt_value)) <= tolerance
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    row = (run_id, config.ENV, check, source, target, float(src_value), float(tgt_value), ok, now)
    storage.write(spark.createDataFrame([row], SCHEMA), config.OPS, "reconciliation_log", "append")
    if not ok:
        raise AssertionError(f"Reconciliation failed [{check}]: {source}={src_value} vs {target}={tgt_value}")
