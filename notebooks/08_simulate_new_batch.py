# Databricks notebook source
# MAGIC %sql
# MAGIC MERGE INTO workspace.ecommerce_bronze.order_changes AS t
# MAGIC
# MAGIC USING (
# MAGIC     SELECT *,
# MAGIC         TIMESTAMP '2026-12-27 11:00:00'
# MAGIC             AS source_updated_at,
# MAGIC         CURRENT_TIMESTAMP() AS ingestion_timestamp,
# MAGIC         'simulated_batch_2' AS source_file
# MAGIC
# MAGIC     FROM VALUES
# MAGIC         (2004, 30, 5, 2, DATE '2026-12-27', 'Completed'),
# MAGIC         (2005, 40, 8, 1, DATE '2026-12-27', 'Pending'),
# MAGIC         (2001, 5, 3, 2, DATE '2026-12-27', 'Cancelled')
# MAGIC
# MAGIC     AS v(
# MAGIC         order_id,
# MAGIC         customer_id,
# MAGIC         product_id,
# MAGIC         quantity,
# MAGIC         order_date,
# MAGIC         status
# MAGIC     )
# MAGIC ) AS s
# MAGIC
# MAGIC ON t.order_id = s.order_id
# MAGIC AND t.source_updated_at = s.source_updated_at
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS pending_records
# MAGIC
# MAGIC FROM workspace.ecommerce_bronze.order_changes s
# MAGIC
# MAGIC CROSS JOIN workspace.ecommerce_silver.pipeline_watermarks w
# MAGIC
# MAGIC WHERE w.pipeline_name = 'order_incremental_pipeline'
# MAGIC AND s.source_updated_at > w.last_processed_timestamp;