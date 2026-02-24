# Databricks notebook source
# MAGIC %md
# MAGIC # 🔐 Unity Catalog Setup — Governance & Security
# MAGIC ### Databricks Lakehouse Portfolio | Author: Sai Teja
# MAGIC
# MAGIC Sets up the full Unity Catalog hierarchy:
# MAGIC - Catalog, Schemas (Bronze/Silver/Gold)
# MAGIC - Storage Credentials & External Locations
# MAGIC - RBAC Roles & Grants
# MAGIC - Row-Level Security (RLS) & Column Masking

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 1. Create Catalog ─────────────────────────────────────────────────────
# MAGIC CREATE CATALOG IF NOT EXISTS ecommerce_lakehouse
# MAGIC   COMMENT 'E-Commerce Lakehouse — Medallion Architecture Demo';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 2. Create Schemas ─────────────────────────────────────────────────────
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_lakehouse.bronze
# MAGIC   COMMENT 'Raw ingested data — full fidelity, append-only';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_lakehouse.silver
# MAGIC   COMMENT 'Cleansed, typed, validated data with PII masking';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_lakehouse.gold
# MAGIC   COMMENT 'Business-ready aggregations for BI and analytics';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 3. Create Service Principals / Groups ──────────────────────────────────
# MAGIC CREATE GROUP IF NOT EXISTS data_engineers;
# MAGIC CREATE GROUP IF NOT EXISTS data_analysts;
# MAGIC CREATE GROUP IF NOT EXISTS bi_consumers;
# MAGIC CREATE GROUP IF NOT EXISTS data_scientists;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 4. Grant Schema-Level Permissions ────────────────────────────────────
# MAGIC -- Data Engineers: full access to all layers
# MAGIC GRANT USE CATALOG ON CATALOG ecommerce_lakehouse TO data_engineers;
# MAGIC GRANT USE SCHEMA  ON SCHEMA ecommerce_lakehouse.bronze TO data_engineers;
# MAGIC GRANT USE SCHEMA  ON SCHEMA ecommerce_lakehouse.silver TO data_engineers;
# MAGIC GRANT USE SCHEMA  ON SCHEMA ecommerce_lakehouse.gold   TO data_engineers;
# MAGIC GRANT ALL PRIVILEGES ON SCHEMA ecommerce_lakehouse.bronze TO data_engineers;
# MAGIC GRANT ALL PRIVILEGES ON SCHEMA ecommerce_lakehouse.silver TO data_engineers;
# MAGIC GRANT ALL PRIVILEGES ON SCHEMA ecommerce_lakehouse.gold   TO data_engineers;
# MAGIC
# MAGIC -- Analysts: Silver + Gold read access
# MAGIC GRANT USE CATALOG ON CATALOG ecommerce_lakehouse TO data_analysts;
# MAGIC GRANT USE SCHEMA  ON SCHEMA ecommerce_lakehouse.silver TO data_analysts;
# MAGIC GRANT USE SCHEMA  ON SCHEMA ecommerce_lakehouse.gold   TO data_analysts;
# MAGIC GRANT SELECT ON SCHEMA ecommerce_lakehouse.silver TO data_analysts;
# MAGIC GRANT SELECT ON SCHEMA ecommerce_lakehouse.gold   TO data_analysts;
# MAGIC
# MAGIC -- BI Consumers: Gold only
# MAGIC GRANT USE CATALOG ON CATALOG ecommerce_lakehouse TO bi_consumers;
# MAGIC GRANT USE SCHEMA  ON SCHEMA ecommerce_lakehouse.gold TO bi_consumers;
# MAGIC GRANT SELECT ON SCHEMA ecommerce_lakehouse.gold TO bi_consumers;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 5. Column-Level Masking Policy (PII Protection) ───────────────────────
# MAGIC -- Mask email column for non-engineer groups
# MAGIC CREATE OR REPLACE FUNCTION ecommerce_lakehouse.silver.mask_email(email STRING)
# MAGIC RETURN CASE
# MAGIC   WHEN IS_MEMBER('data_engineers') THEN email
# MAGIC   ELSE CONCAT(LEFT(email, 3), '***@', REGEXP_EXTRACT(email, '@(.+)$', 1))
# MAGIC END;
# MAGIC
# MAGIC -- Apply masking policy to customers table
# MAGIC ALTER TABLE ecommerce_lakehouse.silver.customers
# MAGIC   ALTER COLUMN email
# MAGIC   SET MASK ecommerce_lakehouse.silver.mask_email;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 6. Row-Level Security — Country-Based Access ───────────────────────────
# MAGIC CREATE OR REPLACE FUNCTION ecommerce_lakehouse.gold.row_filter_by_country(country STRING)
# MAGIC RETURN IS_MEMBER('data_engineers')
# MAGIC     OR IS_MEMBER('data_scientists')
# MAGIC     OR (IS_MEMBER('data_analysts') AND country IN (
# MAGIC             SELECT allowed_country
# MAGIC             FROM ecommerce_lakehouse.silver.analyst_country_access
# MAGIC             WHERE analyst_group = CURRENT_USER()
# MAGIC         ));
# MAGIC
# MAGIC -- Apply row filter to gold fact table
# MAGIC ALTER TABLE ecommerce_lakehouse.gold.fact_sales
# MAGIC   SET ROW FILTER ecommerce_lakehouse.gold.row_filter_by_country
# MAGIC   ON (country);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 7. Delta Table Properties & Optimization ───────────────────────────────
# MAGIC ALTER TABLE ecommerce_lakehouse.gold.fact_sales
# MAGIC   SET TBLPROPERTIES (
# MAGIC     'delta.enableChangeDataFeed' = 'true',
# MAGIC     'delta.autoOptimize.optimizeWrite' = 'true',
# MAGIC     'delta.autoOptimize.autoCompact' = 'true',
# MAGIC     'delta.dataSkippingNumIndexedCols' = '10'
# MAGIC   );
# MAGIC
# MAGIC -- Run OPTIMIZE with Z-ORDER for BI query acceleration
# MAGIC OPTIMIZE ecommerce_lakehouse.gold.fact_sales
# MAGIC   ZORDER BY (customer_id, category, order_date);
# MAGIC
# MAGIC -- Vacuum old snapshots (retain 7 days for time travel)
# MAGIC VACUUM ecommerce_lakehouse.gold.fact_sales RETAIN 168 HOURS;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ─── 8. Verify Setup ────────────────────────────────────────────────────────
# MAGIC SHOW SCHEMAS IN ecommerce_lakehouse;
# MAGIC SHOW GRANTS ON SCHEMA ecommerce_lakehouse.gold;
