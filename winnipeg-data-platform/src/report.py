"""Builds reports/summary.html (the local stand-in for the Power BI layer) and prints a text summary."""
import html

from pyspark.sql import functions as F

from src.common import config, storage


def _table(headers, rows):
    th = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
    tr = "".join("<tr>" + "".join(f"<td>{html.escape(str(c))}</td>" for c in r) + "</tr>" for r in rows)
    return f"<table><tr>{th}</tr>{tr}</table>"


def build(spark):
    g = lambda t: storage.read(spark, config.GOLD, t)  # noqa: E731
    fo, dc = g("fact_orders"), g("dim_customer").filter("is_current")
    by_seg = (fo.join(dc.select("customer_sk", "segment"), "customer_sk").groupBy("segment")
              .agg(F.count("*").alias("orders"), F.round(F.sum("order_total"), 2).alias("revenue"))
              .orderBy(F.desc("revenue")).collect())
    daily = g("fact_311_daily")
    corr = daily.filter("max_temp_c < 50").agg(F.corr("max_temp_c", "request_count")).first()[0]
    last = daily.orderBy(F.desc("request_date")).limit(14).collect()
    versions = (g("dim_customer").groupBy("customer_id").count().filter("count > 1").count())
    runs = (storage.read(spark, config.OPS, "run_log").orderBy(F.desc("ended_at")).limit(25)
            .select("task", "status", "rows_in", "rows_out", "rows_rejected").collect())
    rec = storage.read(spark, config.OPS, "reconciliation_log")
    rec_n, rec_ok = rec.count(), rec.filter("passed").count()
    quar = []
    for t in ("orders", "customers", "requests_311", "weather"):
        if storage.exists(spark, config.OPS, f"quarantine_{t}"):
            quar.append((t, storage.read(spark, config.OPS, f"quarantine_{t}").count()))
    page = f"""<html><head><meta charset="utf-8"><title>Winnipeg Data Platform report</title>
<style>body{{font-family:system-ui;margin:2rem;max-width:960px}}table{{border-collapse:collapse;margin:1rem 0}}
td,th{{border:1px solid #ccc;padding:4px 10px;text-align:left}}th{{background:#f0f0f0}}</style></head><body>
<h1>Winnipeg Operations Data Platform</h1>
<p>Reconciliation checks passed: <b>{rec_ok}/{rec_n}</b> | Customers with SCD2 history: <b>{versions}</b> |
Correlation of daily max temp vs 311 volume: <b>{corr:.2f}</b></p>
<h2>Orders by customer segment (current)</h2>{_table(["segment", "orders", "revenue"], by_seg)}
<h2>311 requests vs weather (last 14 days)</h2>
{_table(["date", "requests", "max temp C", "min temp C", "precip mm"],
        [(r.request_date, r.request_count, r.max_temp_c, r.min_temp_c, r.total_precip_mm) for r in last])}
<h2>Quarantined rows (data quality)</h2>{_table(["table", "rows"], quar)}
<h2>Latest pipeline tasks</h2>{_table(["task", "status", "in", "out", "rejected"], runs)}
</body></html>"""
    config.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (config.REPORT_DIR / "summary.html").write_text(page, encoding="utf-8")
    print(f"\nReconciliation {rec_ok}/{rec_n} passed | SCD2 customers with history: {versions} | corr(temp,311)={corr:.2f}")
    print("Orders by segment:", [(r.segment, r.orders, r.revenue) for r in by_seg])
    print("Quarantined:", quar)
    print(f"Report written to {config.REPORT_DIR / 'summary.html'}")
