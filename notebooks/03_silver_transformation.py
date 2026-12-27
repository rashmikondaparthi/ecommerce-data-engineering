# Databricks notebook source
from pyspark.sql import functions as F

customers = spark.table(
    "workspace.ecommerce_bronze.raw_customers"
)

products = spark.table(
    "workspace.ecommerce_bronze.raw_products"
)

orders = spark.table(
    "workspace.ecommerce_bronze.raw_orders"
)

display(orders.limit(5))

# COMMAND ----------

orders_typed = (
    orders
    .withColumn("order_id", F.col("order_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("status", F.trim(F.col("status")))
)

orders_typed.printSchema()

# COMMAND ----------

duplicates = (
    orders_typed
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
)

display(duplicates)

# COMMAND ----------

orders_deduplicated = orders_typed.dropDuplicates()

print("Before deduplication:", orders_typed.count())
print("After deduplication:", orders_deduplicated.count())

# COMMAND ----------

customers_clean = (
    customers
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("customer_name", F.trim("customer_name"))
    .withColumn("city", F.initcap(F.trim("city")))
    .withColumn("email", F.lower(F.trim("email")))
)

products_clean = (
    products
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("price", F.col("price").cast("decimal(12,2)"))
    .withColumn("product_name", F.trim("product_name"))
)

# COMMAND ----------

invalid_quantities = orders_deduplicated.filter(
    F.col("quantity") <= 0
)

display(invalid_quantities)

# COMMAND ----------

invalid_customers = orders_deduplicated.join(
    customers_clean.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

display(invalid_customers)

# COMMAND ----------

customer_lookup = (
    customers_clean
    .select("customer_id")
    .distinct()
    .withColumn("customer_exists", F.lit(True))
)

product_lookup = (
    products_clean
    .select("product_id")
    .distinct()
    .withColumn("product_exists", F.lit(True))
)

validated_orders = (
    orders_deduplicated
    .join(customer_lookup, "customer_id", "left")
    .join(product_lookup, "product_id", "left")
    .withColumn(
        "rejection_reason",
        F.concat_ws(
            "; ",
            F.when(
                F.col("order_id").isNull(),
                "Missing order ID"
            ),
            F.when(
                F.col("quantity").isNull() |
                (F.col("quantity") <= 0),
                "Invalid quantity"
            ),
            F.when(
                F.col("customer_exists").isNull(),
                "Invalid customer ID"
            ),
            F.when(
                F.col("product_exists").isNull(),
                "Invalid product ID"
            ),
            F.when(
                F.col("order_date").isNull(),
                "Invalid order date"
            )
        )
    )
)

# COMMAND ----------

valid_orders = (
    validated_orders
    .filter(F.col("rejection_reason") == "")
    .drop(
        "customer_exists",
        "product_exists",
        "rejection_reason"
    )
)

rejected_orders = (
    validated_orders
    .filter(F.col("rejection_reason") != "")
    .drop("customer_exists", "product_exists")
    .withColumn("rejected_at", F.current_timestamp())
)

display(rejected_orders)

# COMMAND ----------

raw_count = orders.count()
deduplicated_count = orders_deduplicated.count()
valid_count = valid_orders.count()
rejected_count = rejected_orders.count()

duplicate_count = raw_count - deduplicated_count

print("Raw records:", raw_count)
print("Duplicates removed:", duplicate_count)
print("Valid records:", valid_count)
print("Rejected records:", rejected_count)

assert raw_count == (
    duplicate_count + valid_count + rejected_count
), "Data reconciliation failed"

assert valid_count == (
    valid_orders.select("order_id").distinct().count()
), "Duplicate order IDs remain"

print("Data quality checks passed")

# COMMAND ----------

customers_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.ecommerce_silver.customers"
    )

products_clean.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.ecommerce_silver.products"
    )

valid_orders.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.ecommerce_silver.orders"
    )

rejected_orders.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.ecommerce_silver.quarantine_orders"
    )

print("Silver transformation completed successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.ecommerce_silver;