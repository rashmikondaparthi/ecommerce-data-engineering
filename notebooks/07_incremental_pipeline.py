# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

pending_orders = spark.sql("""
    SELECT s.*
    FROM workspace.ecommerce_bronze.order_changes s
    CROSS JOIN workspace.ecommerce_silver.pipeline_watermarks w
    WHERE w.pipeline_name = 'order_incremental_pipeline'
      AND s.source_updated_at > w.last_processed_timestamp
""")

pending_orders = (
    pending_orders
    .withColumn("order_id", F.col("order_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
)

display(pending_orders)

print("Records to process:", pending_orders.count())

# COMMAND ----------

batch_count = pending_orders.count()

invalid = pending_orders.filter(
    F.col("order_id").isNull() |
    F.col("quantity").isNull() |
    (F.col("quantity") <= 0) |
    F.col("order_date").isNull()
)

assert invalid.count() == 0, "Invalid incoming records"

assert batch_count == (
    pending_orders.select("order_id").distinct().count()
), "Duplicate order IDs in incoming batch"

valid_customers = spark.table(
    "workspace.ecommerce_silver.customers"
).select("customer_id")

valid_products = spark.table(
    "workspace.ecommerce_silver.products"
).select("product_id")

assert pending_orders.join(
    valid_customers, "customer_id", "left_anti"
).count() == 0, "Invalid customer references"

assert pending_orders.join(
    valid_products, "product_id", "left_anti"
).count() == 0, "Invalid product references"

print("Incremental data quality checks passed")

# COMMAND ----------

target_table = "workspace.ecommerce_silver.orders"

if "source_updated_at" not in spark.table(target_table).columns:

    spark.sql(f"""
        ALTER TABLE {target_table}
        ADD COLUMNS (source_updated_at TIMESTAMP)
    """)

before_count = spark.table(target_table).count()

new_order_count = pending_orders.join(
    spark.table(target_table).select("order_id"),
    "order_id",
    "left_anti"
).count()

expected_count = before_count + new_order_count

pending_orders.createOrReplaceTempView(
    "pending_order_changes"
)

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.ecommerce_silver.orders AS target
# MAGIC
# MAGIC USING pending_order_changes AS source
# MAGIC
# MAGIC ON target.order_id = source.order_id
# MAGIC
# MAGIC WHEN MATCHED AND (
# MAGIC     target.source_updated_at IS NULL
# MAGIC     OR source.source_updated_at > target.source_updated_at
# MAGIC )
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC     target.customer_id = source.customer_id,
# MAGIC     target.product_id = source.product_id,
# MAGIC     target.quantity = source.quantity,
# MAGIC     target.order_date = source.order_date,
# MAGIC     target.status = source.status,
# MAGIC     target.ingestion_timestamp = source.ingestion_timestamp,
# MAGIC     target.source_file = source.source_file,
# MAGIC     target.source_updated_at = source.source_updated_at
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC     INSERT (
# MAGIC         order_id,
# MAGIC         customer_id,
# MAGIC         product_id,
# MAGIC         quantity,
# MAGIC         order_date,
# MAGIC         status,
# MAGIC         ingestion_timestamp,
# MAGIC         source_file,
# MAGIC         source_updated_at
# MAGIC     )
# MAGIC     VALUES (
# MAGIC         source.order_id,
# MAGIC         source.customer_id,
# MAGIC         source.product_id,
# MAGIC         source.quantity,
# MAGIC         source.order_date,
# MAGIC         source.status,
# MAGIC         source.ingestion_timestamp,
# MAGIC         source.source_file,
# MAGIC         source.source_updated_at
# MAGIC     );

# COMMAND ----------

after_count = spark.table(target_table).count()

print("Orders before MERGE:", before_count)
print("New orders:", new_order_count)
print("Orders after MERGE:", after_count)

assert after_count == expected_count, "Order count mismatch"

print("MERGE validation passed")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     status,
# MAGIC     source_updated_at
# MAGIC FROM workspace.ecommerce_silver.orders
# MAGIC WHERE source_updated_at IS NOT NULL
# MAGIC ORDER BY source_updated_at DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.ecommerce_silver.pipeline_watermarks AS target
# MAGIC
# MAGIC USING (
# MAGIC     SELECT
# MAGIC         'order_incremental_pipeline' AS pipeline_name,
# MAGIC         MAX(source_updated_at) AS new_watermark
# MAGIC     FROM pending_order_changes
# MAGIC ) AS source
# MAGIC
# MAGIC ON target.pipeline_name = source.pipeline_name
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND source.new_watermark > target.last_processed_timestamp
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC     target.last_processed_timestamp = source.new_watermark;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.ecommerce_silver.pipeline_watermarks;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS unprocessed_records
# MAGIC
# MAGIC FROM workspace.ecommerce_bronze.order_changes s
# MAGIC
# MAGIC CROSS JOIN workspace.ecommerce_silver.pipeline_watermarks w
# MAGIC
# MAGIC WHERE w.pipeline_name = 'order_incremental_pipeline'
# MAGIC   AND s.source_updated_at > w.last_processed_timestamp;