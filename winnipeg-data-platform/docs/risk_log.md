# Risk Log
| ID | Risk | Likelihood | Impact | Mitigation | Status |
|---|---|---|---|---|---|
| K1 | Free-tier limits (Databricks/Azure SQL) stall runs | M | M | Small data volumes; pause resources | Open |
| K2 | 311 API schema/field changes | M | M | mergeSchema, DQ rules, alert | Open |
| K3 | PII leakage to analysts | L | H | Masking, no raw PII in gold, RBAC tests | Open |
| K4 | Late/duplicate source data | H | M | Latest-per-key dedupe, modified_at guard | Mitigated |
| K5 | Scope creep before deadline | M | M | Weekly scope check vs `design_doc.md` | Open |
