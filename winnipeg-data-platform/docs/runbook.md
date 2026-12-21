# Runbook
## Daily job failed (alert received)
1. Open `ops.run_log`: `SELECT * FROM winnipeg_prod.ops.run_log WHERE status='FAILED' ORDER BY ended_at DESC`.
2. Read `error`. Match below:
| Symptom | Likely cause | Action |
|---|---|---|
| JDBC timeout / login failure | Source DB paused or secret rotated | Resume DB / update secret; re-run bronze task |
| Schema mismatch on write | Source column added | Review; `mergeSchema` already on bronze; update silver mapping |
| Reconciliation AssertionError | Dropped rows / duplicate load | Check `ops.reconciliation_log` and `ops.quarantine_*`; re-run silver (idempotent MERGE) |
| "orders without a customer" | Late-arriving customer | Re-run after customer snapshot; if persists, investigate source |
3. Re-run from the failed task in the Databricks Jobs UI (tasks are idempotent).
4. Log incident in `docs/break_it_log.md` with root cause.
## Rollback
`RESTORE TABLE <table> TO VERSION AS OF <n>` (Delta time travel), then redeploy previous tag.
## Release process
PR -> CI (ruff, pytest) -> merge -> auto-deploy Test -> verify -> approve Prod environment -> deploy -> tag release, update CHANGELOG.
