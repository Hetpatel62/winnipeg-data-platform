# Data Dictionary
| Table | Column | Type | Description | Classification |
|---|---|---|---|---|
| silver.customers | customer_id | int | Source PK | Internal |
| silver.customers | email | string | Customer email (masked for non-engineers) | Confidential/PII |
| silver.customers | postal_code | string | Canadian postal code | Confidential/PII |
| gold.dim_customer | customer_sk | bigint | Surrogate key (one per version) | Internal |
| gold.dim_customer | email_hash | string | Salted SHA-256 of email | Internal |
| gold.dim_customer | is_current / effective_from / effective_to | bool/ts | SCD2 versioning | Internal |
| gold.fact_orders | order_id, customer_sk, order_date_key, order_total, status | mixed | One row per active order | Internal |
| gold.fact_311_daily | request_date, request_count, max_temp_c, min_temp_c, total_precip_mm | mixed | Daily 311 volume with weather | Public |
| ops.run_log | run_id, task, status, rows_in/out/rejected, error | mixed | Every task execution | Internal |
| ops.reconciliation_log | check_name, source_count, target_count, passed | mixed | Layer reconciliation | Internal |
| ops.quarantine_* | original columns + _failed_rules | mixed | Rejected rows with reasons | Confidential |
