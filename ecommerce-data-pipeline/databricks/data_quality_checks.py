# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Gate
# MAGIC Runs after `02_silver_cleaning`. This is a hard gate: if any check below
# MAGIC fails past its threshold, the job raises and the Databricks Workflow run
# MAGIC fails, blocking the Snowflake export step downstream (see
# MAGIC `orchestration/databricks_workflow.json`).
# MAGIC
# MAGIC Checks are grouped by dimension, matching the standard DQ framework:
# MAGIC **Completeness, Uniqueness, Validity, Consistency, Timeliness.**

# COMMAND ----------

from pyspark.sql import functions as F

FAILURES = []

def check(name, condition_true, detail=""):
    status = "PASS" if condition_true else "FAIL"
    print(f"[{status}] {name} {detail}")
    if not condition_true:
        FAILURES.append(name)

# COMMAND ----------

# MAGIC %md ## Completeness

# COMMAND ----------

customers = spark.table("ecommerce_silver.customers")
orders = spark.table("ecommerce_silver.orders")
items = spark.table("ecommerce_silver.order_items")
products = spark.table("ecommerce_silver.products")

check("customers.customer_id not null",
      customers.filter(F.col("customer_id").isNull()).count() == 0)
check("customers.email not null",
      customers.filter(F.col("email").isNull()).count() == 0)
check("orders.order_date not null",
      orders.filter(F.col("order_date").isNull()).count() == 0)
check("order_items.quantity not null",
      items.filter(F.col("quantity").isNull()).count() == 0)

# COMMAND ----------

# MAGIC %md ## Uniqueness

# COMMAND ----------

check("customers.customer_id is unique",
      customers.count() == customers.select("customer_id").distinct().count())
check("orders.order_id is unique",
      orders.count() == orders.select("order_id").distinct().count())
check("products.product_id is unique",
      products.count() == products.select("product_id").distinct().count())

# COMMAND ----------

# MAGIC %md ## Validity

# COMMAND ----------

check("products.unit_price >= 0",
      products.filter(F.col("unit_price") < 0).count() == 0)
check("order_items.quantity >= 0",
      items.filter(F.col("quantity") < 0).count() == 0)
check("orders.order_date <= now()",
      orders.filter(F.col("order_date") > F.current_timestamp()).count() == 0)
check("customers.email matches regex",
      customers.filter(~F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")).count() == 0)

# COMMAND ----------

# MAGIC %md ## Consistency / referential integrity

# COMMAND ----------

orphan_order_customers = orders.join(customers, "customer_id", "left_anti").count()
check("orders.customer_id has matching customer", orphan_order_customers == 0,
      detail=f"(orphans={orphan_order_customers})")

orphan_items_orders = items.join(orders, "order_id", "left_anti").count()
check("order_items.order_id has matching order", orphan_items_orders == 0,
      detail=f"(orphans={orphan_items_orders})")

orphan_items_products = items.join(products, "product_id", "left_anti").count()
check("order_items.product_id has matching product", orphan_items_products == 0,
      detail=f"(orphans={orphan_items_products})")

# COMMAND ----------

# MAGIC %md ## Timeliness

# COMMAND ----------

latest_batch = spark.table("ecommerce_bronze.orders").agg(F.max("_ingested_at")).collect()[0][0]
hours_since_load = spark.sql(
    f"SELECT (unix_timestamp(current_timestamp()) - unix_timestamp('{latest_batch}'))/3600 AS h"
).collect()[0]["h"]
check("bronze.orders freshness < 26h", hours_since_load < 26, detail=f"(hours_since_load={hours_since_load:.2f})")

# COMMAND ----------

# MAGIC %md ## Gate

# COMMAND ----------

if FAILURES:
    raise Exception(f"Data quality gate FAILED. {len(FAILURES)} check(s) failed: {FAILURES}")
else:
    print(f"All data quality checks passed ({6+3+4+3+1} checks).")
