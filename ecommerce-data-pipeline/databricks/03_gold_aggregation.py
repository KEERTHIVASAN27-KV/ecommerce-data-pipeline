# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Aggregation & Snowflake Handoff
# MAGIC **Layer:** Gold (business-level, analytics-ready)
# MAGIC **Source:** `ecommerce_silver.*`
# MAGIC **Target:** `ecommerce_gold.*` Delta tables, then unloaded to the
# MAGIC `snowflake_stage` external S3 location that Snowflake's `COPY INTO`
# MAGIC picks up (see snowflake/04_copy_into_raw.sql).
# MAGIC
# MAGIC Design note: heavy transformation (joins, dedup, DQ) happens here in
# MAGIC Databricks/Spark because the raw volumes and semi-structured cleanup are
# MAGIC cheaper on Spark. dbt-on-Snowflake is then used for the *business logic*
# MAGIC layer (marts, metrics, semantic modeling) that analysts/BI need,
# MAGIC following the classic "ELT: heavy E+L upstream, T close to the
# MAGIC warehouse for the business layer" split.

# COMMAND ----------

from pyspark.sql import functions as F

spark.sql("CREATE DATABASE IF NOT EXISTS ecommerce_gold")

customers = spark.table("ecommerce_silver.customers")
products = spark.table("ecommerce_silver.products")
orders = spark.table("ecommerce_silver.orders")
items = spark.table("ecommerce_silver.order_items")

# COMMAND ----------

# MAGIC %md ## Gold: order_line_facts (order_items enriched, one row per line item)

# COMMAND ----------

order_line_facts = (
    items.alias("i")
    .join(orders.select("order_id", "customer_id", "order_date", "order_status").alias("o"),
          "order_id")
    .join(products.select("product_id", "product_name", "category").alias("p"), "product_id")
    .withColumn("line_amount", F.round(F.col("i.quantity") * F.col("i.unit_price"), 2))
    .select(
        "order_item_id", "order_id", "customer_id", "product_id", "product_name",
        "category", "order_date", "order_status", "quantity", "unit_price", "line_amount",
    )
)

order_line_facts.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_gold.order_line_facts")

# COMMAND ----------

# MAGIC %md ## Gold: customer_order_summary

# COMMAND ----------

customer_order_summary = (
    order_line_facts
    .filter(F.col("order_status").isin("delivered", "shipped", "placed"))
    .groupBy("customer_id")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("line_amount").alias("lifetime_value"),
        F.max("order_date").alias("last_order_date"),
        F.min("order_date").alias("first_order_date"),
    )
    .join(customers.select("customer_id", "country", "loyalty_tier"), "customer_id", "left")
)

customer_order_summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_gold.customer_order_summary")

# COMMAND ----------

# MAGIC %md ## Export gold tables to the Snowflake load stage (Parquet on S3)

# COMMAND ----------

EXPORT_PATH = "s3://ecom-curated-zone/snowflake_stage"

for t in ["order_line_facts", "customer_order_summary"]:
    (
        spark.table(f"ecommerce_gold.{t}")
        .write.mode("overwrite")
        .format("parquet")
        .save(f"{EXPORT_PATH}/{t}/")
    )
    print(f"Exported ecommerce_gold.{t} -> {EXPORT_PATH}/{t}/")

# COMMAND ----------

# MAGIC %md
# MAGIC Also export the cleaned SILVER tables (not just gold) - Snowflake/dbt
# MAGIC will do its own business-layer transforms on top of clean silver data,
# MAGIC so both layers are handed off.

# COMMAND ----------

for t in ["customers", "products", "orders", "order_items", "reviews"]:
    (
        spark.table(f"ecommerce_silver.{t}")
        .write.mode("overwrite")
        .format("parquet")
        .save(f"{EXPORT_PATH}/silver_{t}/")
    )
    print(f"Exported ecommerce_silver.{t} -> {EXPORT_PATH}/silver_{t}/")
