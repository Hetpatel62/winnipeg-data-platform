# Break-It Log
Every scenario below is an automated test in `tests/test_pipeline.py` (run `pytest -q`) and part of `python -m src.demo`.

| # | Scenario | How it is triggered | Behaviour verified | Test |
|---|---|---|---|---|
| 1 | Schema drift | Source adds a `channel` column to orders | Bronze absorbs it; silver (explicit columns) unaffected; run succeeds | `test_schema_drift_does_not_break_pipeline` |
| 2 | Duplicate load | Watermark reset, same rows extracted again | Silver row count unchanged, no duplicate keys | `test_duplicate_load_is_idempotent` |
| 3 | Late/stale update | Merge rule `s.modified_at > t.modified_at` | Older versions never overwrite newer rows | `test_duplicate_load_is_idempotent` |
| 4 | Source delete | Soft delete (`is_deleted`) at source | Row removed from silver and gold | `test_source_deletes_and_updates_propagate_to_silver` |
| 5 | Bad data | Negative totals, unknown/missing customers | Rows land in `ops.quarantine_orders` with rule names; load succeeds | `test_bad_rows_are_quarantined_not_loaded` |
| 6 | API outage | `WDP_FORCE_FAIL=311` | 3 attempts with backoff, FAILED row in `ops.run_log`, alert raised | `test_api_outage_retries_then_fails_loudly` |
| 7 | Failure between layers | Outage after bronze orders succeeded | Next run merges the orders missed by the failed run (silver watermark) | demo step 3-4 |
| 8 | PII leakage | Raw PII column added to a gold table | `governance_checks` raises | `test_no_raw_pii_in_gold_and_analyst_view_masked` |

## Root-cause fix recorded during development
Silver originally processed only the current run's bronze rows. After a failed run, orders already ingested into bronze
were never merged. Root cause: coupling silver's input to `run_id`. Fix: silver keeps its own watermark on
`_ingested_at` and advances it only after a successful merge.
