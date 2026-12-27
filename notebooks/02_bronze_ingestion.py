# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC workspace.ecommerce_bronze.raw_files;

# COMMAND ----------

import csv
import json
import random

from datetime import date, timedelta

random.seed(42)

base_path = "/Volumes/workspace/ecommerce_bronze/raw_files"

# COMMAND ----------

cities = [
    "Hyderabad",
    "Bangalore",
    "Mumbai",
    "Chennai",
    "Pune"
]

customers = []

for i in range(1, 101):
    customers.append({
        "customer_id": i,
        "customer_name": f"Customer_{i}",
        "city": random.choice(cities),
        "email": f"customer{i}@example.com"
    })

with open(f"{base_path}/customers.csv", "w", newline="") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=customers[0].keys()
    )
    writer.writeheader()
    writer.writerows(customers)

print("Customers generated:", len(customers))

# COMMAND ----------

categories = [
    "Electronics",
    "Clothing",
    "Home",
    "Books"
]

products = []

for i in range(1, 21):
    products.append({
        "product_id": i,
        "product_name": f"Product_{i}",
        "category": random.choice(categories),
        "price": random.randint(100, 50000)
    })

with open(f"{base_path}/products.json", "w") as f:
    for product in products:
        f.write(json.dumps(product) + "\n")

print("Products generated:", len(products))

# COMMAND ----------

orders = []

for i in range(1, 1001):
    orders.append({
        "order_id": i,
        "customer_id": random.randint(1, 100),
        "product_id": random.randint(1, 20),
        "quantity": random.randint(1, 5),
        "order_date": str(
            date(2026, 12, 1) +
            timedelta(days=random.randint(0, 25))
        ),
        "status": random.choice([
            "Completed",
            "Pending",
            "Cancelled"
        ])
    })

# Add duplicate records
orders.extend([row.copy() for row in orders[:10]])

# Add an invalid quantity
orders.append({
    "order_id": 1001,
    "customer_id": 10,
    "product_id": 5,
    "quantity": -2,
    "order_date": "2026-12-26",
    "status": "Completed"
})

# Add an invalid customer ID
orders.append({
    "order_id": 1002,
    "customer_id": 999,
    "product_id": 5,
    "quantity": 2,
    "order_date": "2026-12-26",
    "status": "Completed"
})

with open(f"{base_path}/orders.csv", "w", newline="") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=orders[0].keys()
    )
    writer.writeheader()
    writer.writerows(orders)

print("Orders generated:", len(orders))

# COMMAND ----------

display(dbutils.fs.ls(base_path))

# COMMAND ----------

customers_df = spark.read.option("header", True).csv(
    f"{base_path}/customers.csv"
)

products_df = spark.read.json(
    f"{base_path}/products.json"
)

orders_df = spark.read.option("header", True).csv(
    f"{base_path}/orders.csv"
)

display(orders_df.limit(10))

# COMMAND ----------

print("Customers:", customers_df.count())
print("Products:", products_df.count())
print("Orders:", orders_df.count())


# COMMAND ----------

orders_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

bronze_customers = (
    customers_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit("customers.csv"))
)

bronze_products = (
    products_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit("products.json"))
)

bronze_orders = (
    orders_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", lit("orders.csv"))
)

display(bronze_orders.limit(5))

# COMMAND ----------

bronze_customers.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce_bronze.raw_customers")

bronze_products.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce_bronze.raw_products")

bronze_orders.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.ecommerce_bronze.raw_orders")

print("Bronze ingestion completed successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.ecommerce_bronze;