-- Unity Catalog governance (run per environment; replace winnipeg_prod as needed)
-- 1) Classification tags
ALTER TABLE winnipeg_prod.silver.customers SET TAGS ('classification' = 'confidential');
ALTER TABLE winnipeg_prod.silver.customers ALTER COLUMN email SET TAGS ('pii' = 'true', 'classification' = 'confidential');
ALTER TABLE winnipeg_prod.silver.customers ALTER COLUMN postal_code SET TAGS ('pii' = 'true', 'classification' = 'confidential');
ALTER TABLE winnipeg_prod.gold.fact_orders SET TAGS ('classification' = 'internal');
ALTER TABLE winnipeg_prod.silver.requests_311 SET TAGS ('classification' = 'public');

-- 2) Column mask: only engineers/admins see raw email
CREATE OR REPLACE FUNCTION winnipeg_prod.silver.mask_email(email STRING)
RETURNS STRING RETURN CASE WHEN is_account_group_member('data_engineers') THEN email ELSE '***MASKED***' END;
ALTER TABLE winnipeg_prod.silver.customers ALTER COLUMN email SET MASK winnipeg_prod.silver.mask_email;

-- 3) Role-based access
GRANT USE CATALOG ON CATALOG winnipeg_prod TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA winnipeg_prod.gold TO `data_analysts`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA winnipeg_prod.silver TO `data_engineers`;
GRANT ALL PRIVILEGES ON CATALOG winnipeg_prod TO `data_admins`;
REVOKE ALL PRIVILEGES ON SCHEMA winnipeg_prod.bronze FROM `data_analysts`;
