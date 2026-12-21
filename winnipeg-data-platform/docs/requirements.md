# Requirements (Project 1)
Business question: How do weather and service demand (311) relate, and how are orders trending by customer segment?
| ID | Requirement | Priority |
|----|-------------|----------|
| R1 | Ingest orders/customers from Azure SQL incrementally (new, changed, deleted) | Must |
| R2 | Ingest Winnipeg 311 requests daily via API | Must |
| R3 | Ingest Environment Canada daily weather files | Must |
| R4 | Track customer attribute history (city, segment) - SCD Type 2 | Must |
| R5 | Reject/quarantine invalid rows without failing the load | Must |
| R6 | Reconcile row counts between layers on every run | Must |
| R7 | Alert on failure (Teams/Slack webhook) | Must |
| R8 | Raw PII not exposed to analysts | Must |
| R9 | Daily refresh by 7:00 AM CT | Should |
## Non-functional
Re-runnable (idempotent), environments isolated, all changes via PR.
