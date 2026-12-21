"""Run log, retry with backoff, failure alerts."""
import functools
import logging
import time
import traceback
from datetime import datetime, timezone

import requests

from . import config, storage

log = logging.getLogger("wdp")
RUN_LOG_SCHEMA = ("run_id string, env string, task string, status string, rows_in long, rows_out long, "
                  "rows_rejected long, started_at timestamp, ended_at timestamp, error string")


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def send_alert(msg: str):
    log.error("ALERT: %s", msg)
    if config.ALERT_WEBHOOK:
        try:
            requests.post(config.ALERT_WEBHOOK, json={"text": msg}, timeout=10)
        except requests.RequestException:
            log.warning("alert webhook unreachable")


def log_run(spark, run_id, task, status, rows_in=None, rows_out=None, rows_rejected=None, started=None, error=None):
    row = (run_id, config.ENV, task, status, rows_in, rows_out, rows_rejected, started, _now(), (error or "")[:4000])
    storage.write(spark.createDataFrame([row], RUN_LOG_SCHEMA), config.OPS, "run_log", "append")


def retry(times=3):
    def deco(fn):
        @functools.wraps(fn)
        def wrapper(*a, **kw):
            for i in range(1, times + 1):
                try:
                    return fn(*a, **kw)
                except Exception as e:  # noqa: BLE001 - retry any transient failure
                    if i == times:
                        raise
                    log.warning("%s failed (%s); retry %d/%d", fn.__name__, e, i, times - 1)
                    time.sleep(config.RETRY_DELAY * i)
        return wrapper
    return deco


def tracked(task_name):
    """Wrap task(spark, run_id) -> (rows_in, rows_out, rows_rejected): logs status, alerts on failure."""
    def deco(fn):
        @functools.wraps(fn)
        def wrapper(spark, run_id, *a, **kw):
            started = _now()
            try:
                r_in, r_out, r_rej = fn(spark, run_id, *a, **kw)
                log_run(spark, run_id, task_name, "SUCCESS", r_in, r_out, r_rej, started)
                log.info("%-28s OK   in=%s out=%s rejected=%s", task_name, r_in, r_out, r_rej)
                return r_in, r_out, r_rej
            except Exception:
                err = traceback.format_exc()
                log_run(spark, run_id, task_name, "FAILED", started=started, error=err)
                send_alert(f"[{config.ENV}] {task_name} FAILED run={run_id}\n{err[-600:]}")
                raise
        return wrapper
    return deco
