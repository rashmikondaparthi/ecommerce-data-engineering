# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC workspace.ecommerce_gold.dim_customers_history
# MAGIC
# MAGIC USING DELTA
# MAGIC
# MAGIC AS SELECT
# MAGIC     CONCAT(CAST(customer_id AS STRING), '_20261201')
# MAGIC         AS customer_version_key,
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     city,
# MAGIC     email,
# MAGIC     DATE '2026-12-01' AS effective_start,
# MAGIC     CAST(NULL AS DATE) AS effective_end,
# MAGIC     TRUE AS is_current
# MAGIC
# MAGIC FROM workspace.ecommerce_silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.ecommerce_gold.dim_customers_history
# MAGIC WHERE customer_id = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW customer_changes AS
# MAGIC
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     customer_name,
# MAGIC     'Delhi' AS city,
# MAGIC     email,
# MAGIC     DATE '2026-12-27' AS effective_date
# MAGIC
# MAGIC FROM workspace.ecommerce_silver.customers
# MAGIC
# MAGIC WHERE customer_id = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW changed_customers AS
# MAGIC
# MAGIC SELECT s.*
# MAGIC
# MAGIC FROM customer_changes s
# MAGIC
# MAGIC JOIN workspace.ecommerce_gold.dim_customers_history t
# MAGIC     ON s.customer_id = t.customer_id
# MAGIC
# MAGIC WHERE t.is_current = TRUE
# MAGIC   AND NOT (t.city <=> s.city)
# MAGIC   AND s.effective_date > t.effective_start;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.ecommerce_gold.dim_customers_history AS target
# MAGIC
# MAGIC USING (
# MAGIC     SELECT
# MAGIC         customer_id AS merge_key,
# MAGIC         *
# MAGIC     FROM changed_customers
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         CAST(NULL AS INT) AS merge_key,
# MAGIC         *
# MAGIC     FROM changed_customers
# MAGIC ) AS source
# MAGIC
# MAGIC ON target.customer_id = source.merge_key
# MAGIC AND target.is_current = TRUE
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC     UPDATE SET
# MAGIC         target.is_current = FALSE,
# MAGIC         target.effective_end = source.effective_date
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT (
# MAGIC         customer_version_key,
# MAGIC         customer_id,
# MAGIC         customer_name,
# MAGIC         city,
# MAGIC         email,
# MAGIC         effective_start,
# MAGIC         effective_end,
# MAGIC         is_current
# MAGIC     )
# MAGIC     VALUES (
# MAGIC         CONCAT(
# MAGIC             CAST(source.customer_id AS STRING),
# MAGIC             '_',
# MAGIC             DATE_FORMAT(source.effective_date, 'yyyyMMdd')
# MAGIC         ),
# MAGIC         source.customer_id,
# MAGIC         source.customer_name,
# MAGIC         source.city,
# MAGIC         source.email,
# MAGIC         source.effective_date,
# MAGIC         NULL,
# MAGIC         TRUE
# MAGIC     );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     city,
# MAGIC     effective_start,
# MAGIC     effective_end,
# MAGIC     is_current
# MAGIC FROM workspace.ecommerce_gold.dim_customers_history
# MAGIC WHERE customer_id = 1
# MAGIC ORDER BY effective_start;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     customer_id,
# MAGIC     COUNT(*) AS active_versions
# MAGIC FROM workspace.ecommerce_gold.dim_customers_history
# MAGIC WHERE is_current = TRUE
# MAGIC GROUP BY customer_id
# MAGIC HAVING COUNT(*) > 1;