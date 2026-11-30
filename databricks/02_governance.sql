-- Databricks notebook source
-- MAGIC %md
-- MAGIC # shopfast governance
-- MAGIC run 01_shopfast_pipeline first

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA shopfast;
SELECT current_user() AS me, is_member('admins') AS workspace_admin;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION mask_card(card STRING)
  RETURN CASE WHEN is_account_group_member('payments_admins') THEN card
              WHEN card IS NULL THEN NULL
              ELSE concat('************', right(card, 4)) END;

ALTER TABLE bronze_sales ALTER COLUMN card_number SET MASK mask_card;
ALTER TABLE silver_sales ALTER COLUMN card_number SET MASK mask_card;
ALTER TABLE silver_sales ALTER COLUMN card_number SET TAGS ('pii' = 'payment_card', 'pci' = 'true');
SELECT event_id, store_id, payment_type, card_number FROM silver_sales WHERE payment_type = 'CARD' LIMIT 5;

-- COMMAND ----------

CREATE OR REPLACE TABLE manager_regions (principal STRING, region STRING);
INSERT INTO manager_regions VALUES
  ('midwest.manager@shopfast.example', 'MIDWEST'),
  ('west.manager@shopfast.example',    'WEST');

CREATE OR REPLACE FUNCTION region_visible_to(principal STRING, r STRING)
  RETURN EXISTS (SELECT 1 FROM manager_regions m WHERE m.principal = principal AND m.region = r);
-- admins and finance see every region
CREATE OR REPLACE FUNCTION gold_region_filter(r STRING)
  RETURN is_member('admins') OR is_account_group_member('finance') OR region_visible_to(current_user(), r);

ALTER TABLE gold_store_15m SET ROW FILTER gold_region_filter ON (region);

SELECT region,
       region_visible_to('midwest.manager@shopfast.example', region) AS midwest_manager_sees,
       region_visible_to('west.manager@shopfast.example', region)    AS west_manager_sees,
       COUNT(*) AS gold_rows
FROM gold_store_15m GROUP BY region ORDER BY region;

-- COMMAND ----------

GRANT USE SCHEMA ON SCHEMA shopfast TO `account users`;
GRANT SELECT ON TABLE gold_store_15m TO `account users`;   -- still row-filtered + masked
-- free edition has no groups so these stay commented out
-- GRANT SELECT ON TABLE silver_sales     TO `analysts`;
-- GRANT SELECT ON TABLE gold_store_15m   TO `store_managers`;
-- GRANT SELECT ON SCHEMA shopfast        TO `finance`;
-- GRANT MODIFY ON SCHEMA shopfast        TO `data_engineers`;
SHOW GRANTS ON TABLE gold_store_15m;

-- COMMAND ----------

SELECT source_table_full_name, target_table_full_name, entity_type, event_time
FROM system.access.table_lineage
WHERE target_table_full_name LIKE 'workspace.shopfast.%'
ORDER BY event_time DESC LIMIT 20;

-- COMMAND ----------

DESCRIBE HISTORY gold_store_15m;
