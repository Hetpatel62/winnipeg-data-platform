# Design Doc (fill from your stakeholder interview)
**Stakeholder:** <name / role>   **Interview date:** <date>
## Needs captured (their words)
1. <need>
2. <need>
## Scope
In: 3 sources, medallion pipeline, star schema, governance, CI/CD, 3-4 page Power BI.
Out: real-time streaming, ML.
## Design decisions
- Watermark + MERGE over CDF: simple to explain, handles late rows with modified_at guard.
- Soft deletes at source so incremental extraction can see deletions.
- SCD2 on customer only (city/segment change); other dims are type 1.
## Estimates vs actuals
| Task | Estimate (h) | Actual (h) |
|---|---|---|
| Bronze ingest | | |
| Silver + DQ | | |
| Gold + SCD2 | | |
| Governance | | |
| CI/CD | | |
| Power BI | | |
## Sign-off
Stakeholder reviewed Power BI pages on <date>: <feedback>
