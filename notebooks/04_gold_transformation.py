# Databricks notebook source
from pyspark.sql import functions as F

customers = spark.table(
    "workspace.ecommerce_silver.customers"
)

products = spark.table(
    "workspace.ecommerce_silver.products"
)

orders = spark.table(
    "workspace.ecommerce_silver.orders"
)

print("Customers:", customers.count())
print("Products:", products.count())
print("Orders:", orders.count())

# COMMAND ----------

dim_customers = customers.select(
    "customer_id",
    "customer_name",
    "city",
    "email"
)

dim_products = products.select(
    "product_id",
    "product_name",
    "category",
    "price"
)

display(dim_customers.limit(5))
display(dim_products.limit(5))

# COMMAND ----------

dim_date = (
    spark.sql("""
        SELECT EXPLODE(
            SEQUENCE(
                MIN(order_date),
                MAX(order_date),
                INTERVAL 1 DAY
            )
        ) AS full_date
        FROM workspace.ecommerce_silver.orders
    """)
    .withColumn(
        "date_key",
        F.date_format("full_date", "yyyyMMdd").cast("int")
    )
    .withColumn("year", F.year("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
)

display(dim_date)

# COMMAND ----------

fact_orders = (
    orders
    .join(
        products.select("product_id", "price"),
        on="product_id",
        how="inner"
    )
    .withColumnRenamed("price", "unit_price")
    .withColumn(
        "order_amount",
        F.col("quantity") * F.col("unit_price")
    )
    .withColumn(
        "date_key",
        F.date_format("order_date", "yyyyMMdd").cast("int")
    )
    .select(
        "order_id",
        "customer_id",
        "product_id",
        "date_key",
        "order_date",
        "quantity",
        "unit_price",
        "order_amount",
        "status"
    )
)

display(fact_orders.limit(10))

# COMMAND ----------

daily_sales = (
    fact_orders
    .groupBy("order_date")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum(
            F.when(F.col("status") == "Completed", 1)
            .otherwise(0)
        ).alias("completed_orders"),
        F.sum(
            F.when(
                F.col("status") == "Completed",
                F.col("order_amount")
            ).otherwise(0)
        ).alias("completed_sales_value")
    )
    .orderBy("order_date")
)

display(daily_sales)

# COMMAND ----------

silver_count = orders.count()
fact_count = fact_orders.count()

print("Silver orders:", silver_count)
print("Gold fact orders:", fact_count)

assert silver_count == fact_count, "Fact table count mismatch"

assert fact_count == (
    fact_orders.select("order_id").distinct().count()
), "Duplicate order IDs found"

print("Gold validation passed")

# COMMAND ----------

gold_tables = {
    "dim_customers": dim_customers,
    "dim_products": dim_products,
    "dim_date": dim_date,
    "fact_orders": fact_orders,
    "daily_sales": daily_sales
}

for table_name, dataframe in gold_tables.items():

    dataframe.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(
            f"workspace.ecommerce_gold.{table_name}"
        )

    print(f"Created: {table_name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.ecommerce_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     c.city,
# MAGIC     COUNT(f.order_id) AS completed_orders,
# MAGIC     SUM(f.order_amount) AS completed_sales_value
# MAGIC FROM workspace.ecommerce_gold.fact_orders f
# MAGIC JOIN workspace.ecommerce_gold.dim_customers c
# MAGIC     ON f.customer_id = c.customer_id
# MAGIC WHERE f.status = 'Completed'
# MAGIC GROUP BY c.city
# MAGIC ORDER BY completed_sales_value DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.product_name,
# MAGIC     p.category,
# MAGIC     SUM(f.quantity) AS total_units_sold,
# MAGIC     SUM(f.order_amount) AS completed_sales_value
# MAGIC FROM workspace.ecommerce_gold.fact_orders f
# MAGIC JOIN workspace.ecommerce_gold.dim_products p
# MAGIC     ON f.product_id = p.product_id
# MAGIC WHERE f.status = 'Completed'
# MAGIC GROUP BY p.product_name, p.category
# MAGIC ORDER BY completed_sales_value DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'Completed'
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS completed_orders,
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'Cancelled'
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS cancelled_orders,
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'Completed'
# MAGIC         THEN order_amount ELSE 0 END
# MAGIC     ) AS completed_sales_value
# MAGIC FROM workspace.ecommerce_gold.fact_orders;