# Winnipeg Operations Data Platform

An end-to-end, **runnable** data engineering project (PySpark, medallion architecture, incremental loads, SCD2,
data quality, governance, CI/CD). Clone it and run it locally in one command; no cloud account needed.

```bash
# requirements: Python 3.10+ and Java 11/17/21  (check: java -version)
pip install -r requirements.txt
python -m src.demo          # ~3 minutes: full load, incremental load, outage + recovery, schema drift, report
pytest -q                   # 16 tests: unit + end-to-end pipeline behaviour (~2 minutes)
```
Or with Docker: `docker build -t wdp . && docker run --rm wdp`.
Open `reports/summary.html` after the demo (stand-in for the Power BI layer).

## What it demonstrates
**Project 1: pipeline**
| Capability | Where |
|---|---|
| 3 sources: operational DB (SQLite standing in for Azure SQL), 311 API, weather CSV | `src/sources/`, `src/pipeline/bronze.py` |
| Incremental load: watermark, newest-row-per-key, MERGE with source deletes, late rows ignored | `bronze.py`, `silver.py` |
| Star schema, SCD Type 2 customer dimension, point-in-time fact join | `src/pipeline/gold.py` |
| Run log, retries with backoff, failure alerts (console + optional Teams/Slack webhook) | `src/common/run_log.py` |
| Data quality rules, quarantine tables with the failed rule names | `src/common/dq.py` |
| Reconciliation between layers (counts and amounts), logged and enforced | `src/common/reconcile.py` |
| Dev/Test/Prod separation | `PIPELINE_ENV`, `databricks.yml` targets |

**Project 2: governance + DevOps**
| Capability | Where |
|---|---|
| PII classification, no raw PII in gold (enforced), masked analyst table | `src/governance.py` |
| Unity Catalog tags, column masks, role-based grants (Databricks) | `sql/governance.sql` |
| Retention policy + purge job | `docs/retention_policy.md`, `src/pipeline/purge.py` |
| CI: lint + 16 tests on every PR; gated Test -> Prod deploy | `.github/workflows/ci.yml` |
| Runbook, risk log, design doc, status updates, break-it log, data dictionary, source-to-target mapping | `docs/` |

## How it runs
- **Local (default):** Spark local mode, Parquet folders under `warehouse/`, simulated source systems under `data/`.
  The silver upsert uses a DataFrame implementation with the *same semantics* as the Delta MERGE.
- **Databricks:** detected automatically (`DATABRICKS_RUNTIME_VERSION`). Uses Unity Catalog tables, Delta, a real
  `MERGE INTO`, and JDBC to Azure SQL. Deploy with `databricks bundle deploy -t dev`. This path is not covered by the tests.
- Real 311 data: `WDP_LIVE_API=1 python -m src.run_pipeline` (verify the dataset id in `src/common/config.py`).

## Useful commands
```bash
python -m src.run_pipeline --reset --init     # fresh simulated source systems
python -m src.run_pipeline                    # run the pipeline (incremental after the first run)
python -m src.run_pipeline --changes          # simulate a day of source changes, then load it
python -m src.run_pipeline --changes --schema-drift
python -m src.run_pipeline --purge            # retention purge
python -m src.run_pipeline --report           # rebuild reports/summary.html
```
Data in this repo is synthetic and deterministic (seeded). No real customer data is used.
