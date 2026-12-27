# Databricks notebook source
print("E-Commerce Data Engineering Project")

print("Spark Version:", spark.version)

# COMMAND ----------

data = [
    (101, "Laptop", 55000),
    (102, "Mobile", 25000),
    (103, "Headphones", 2000),
    (104, "Keyboard", 1500)
]

columns = ["product_id", "product_name", "price"]

df = spark.createDataFrame(data, columns)

display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.ecommerce_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.ecommerce_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.ecommerce_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;