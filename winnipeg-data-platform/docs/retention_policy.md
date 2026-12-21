# Retention Policy
| Data | Retention | Mechanism |
|---|---|---|
| bronze.orders | 365 days | weekly purge job + VACUUM |
| bronze.requests_311 | 730 days | weekly purge job |
| ops.run_log | 180 days | weekly purge job |
| ops.quarantine_* | 90 days | weekly purge job |
| silver/gold | Life of business need; reviewed annually | manual review |
Purge job: `src/pipeline/04_purge.py` (scheduled Sundays 03:00 CT). Each run is logged in `ops.run_log` with rows deleted.
Privacy: raw PII exists only in bronze/silver customers; masked by column mask; absent from gold.
