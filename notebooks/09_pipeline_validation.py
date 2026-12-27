# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT 'Silver' AS layer, COUNT(*) AS total_orders
# MAGIC FROM workspace.ecommerce_silver.orders
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold', COUNT(*)
# MAGIC FROM workspace.ecommerce_gold.fact_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, status
# MAGIC FROM workspace.ecommerce_gold.fact_orders
# MAGIC WHERE order_id = 2001;