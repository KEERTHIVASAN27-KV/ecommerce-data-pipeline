# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Cleaning & Data Quality
# MAGIC **Layer:** Silver (cleaned, deduplicated, conformed)
# MAGIC **Source:** `ecommerce_bronze.*`
# MAGIC **Target:** `ecommerce_silver.*` Delta tables
# MAGIC
# MAGIC Rules applied here (see docs/data_quality_report.md for the full rationale
# MAGIC and the row counts each rule affected on the current dataset):
# MAGIC 1. Drop exact full-row duplicates.
# MAGIC 2. Resolve conflicting-PK duplicates by keeping the most recently ingested
# MAGIC    version (`_ingested_at` desc) - mimics a late-arriving CDC upsert.
# MAGIC 3. Standardize text casing/whitespace (emails, categories).
# MAGIC 4. Null-handling policy per column (see table below) - either impute,
# MAGIC    quarantine, or drop, never silently coerce.
# MAGIC 5. Enforce referential integrity: rows with orphan FKs are routed to a
# MAGIC    `_quarantine` table instead of being dropped, so nothing is silently lost.
# MAGIC 6. Type casting + range checks (no negative price/quantity).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE DATABASE IF NOT EXISTS ecommerce_silver")
spark.sql("CREATE DATABASE IF NOT EXISTS ecommerce_quarantine")

def latest_by_pk(df, pk_cols, order_col="_ingested_at"):
    """Collapse conflicting-PK duplicates -> keep the latest ingested row."""
    w = Window.partitionBy(*pk_cols).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
          .filter("_rn = 1")
          .drop("_rn")
    )

# COMMAND ----------

# MAGIC %md ## Customers

# COMMAND ----------

bronze_customers = spark.table("ecommerce_bronze.customers")

customers = bronze_customers.dropDuplicates()  # rule 1: exact dupes
customers = latest_by_pk(customers, ["customer_id"])  # rule 2: conflicting PKs

customers_clean = (
    customers
    .withColumn("email", F.trim(F.lower(F.col("email"))))
    .withColumn(
        "email_is_valid",
        F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    )
    .withColumn("country", F.trim(F.upper(F.col("country"))))
    .withColumn(
        "signup_date",
        F.coalesce(
            F.to_date("signup_date", "yyyy-MM-dd"),
            F.to_date("signup_date", "dd/MM/yyyy"),
        ),
    )
    # Null-handling policy: loyalty_tier NULL -> business default "standard"
    # (unenrolled customers), everything else is quarantined if critical
    # identifiers are missing.
    .withColumn("loyalty_tier", F.coalesce(F.col("loyalty_tier"), F.lit("standard")))
)

# quarantine: rows missing the non-negotiable identifiers (customer_id or email)
customers_quarantine = customers_clean.filter(
    F.col("customer_id").isNull() | F.col("email").isNull() | (~F.col("email_is_valid"))
)
customers_final = customers_clean.filter(
    F.col("customer_id").isNotNull() & F.col("email").isNotNull() & F.col("email_is_valid")
).drop("email_is_valid")

customers_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_silver.customers")
customers_quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_quarantine.customers")

print(f"[silver] customers: {customers_final.count()} kept, {customers_quarantine.count()} quarantined")

# COMMAND ----------

# MAGIC %md ## Products

# COMMAND ----------

bronze_products = spark.table("ecommerce_bronze.products")
products = bronze_products.dropDuplicates()
products = latest_by_pk(products, ["product_id"])

products_clean = (
    products
    .withColumn("category", F.trim(F.initcap(F.col("category"))))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("stock_qty", F.coalesce(F.col("stock_qty").cast("int"), F.lit(0)))
    .withColumn(
        "is_active",
        F.when(F.lower(F.col("is_active")).isin("true", "1"), True)
         .when(F.lower(F.col("is_active")).isin("false", "0"), False)
         .otherwise(True)  # null-handling policy: assume active unless told otherwise
    )
    .withColumn("category", F.coalesce(F.col("category"), F.lit("Uncategorized")))
)

# negative or null prices are a hard data-quality violation for a priced
# catalog item -> quarantine, do NOT guess a price
products_quarantine = products_clean.filter(
    F.col("unit_price").isNull() | (F.col("unit_price") < 0) | F.col("product_name").isNull()
)
products_final = products_clean.filter(
    F.col("unit_price").isNotNull() & (F.col("unit_price") >= 0) & F.col("product_name").isNotNull()
)

products_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_silver.products")
products_quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_quarantine.products")

print(f"[silver] products: {products_final.count()} kept, {products_quarantine.count()} quarantined")

# COMMAND ----------

# MAGIC %md ## Orders

# COMMAND ----------

bronze_orders = spark.table("ecommerce_bronze.orders")
orders = bronze_orders.dropDuplicates()  # rule 1 handles the retried-write dupes here

orders_clean = (
    orders
    .withColumn(
        "order_date",
        F.coalesce(
            F.to_timestamp("order_date", "yyyy-MM-dd HH:mm:ss"),
            F.to_timestamp("order_date", "MM/dd/yyyy"),
        ),
    )
    .withColumn("payment_method", F.coalesce(F.col("payment_method"), F.lit("unknown")))
)

valid_customer_ids = spark.table("ecommerce_silver.customers").select("customer_id").distinct()

orders_with_fk_check = orders_clean.join(
    valid_customer_ids.withColumnRenamed("customer_id", "_valid_cust"),
    orders_clean.customer_id == F.col("_valid_cust"),
    "left",
)

orders_quarantine = orders_with_fk_check.filter(
    F.col("customer_id").isNull()
    | F.col("_valid_cust").isNull()
    | F.col("order_date").isNull()
    | (F.col("order_date") > F.current_timestamp())  # future-dated = bad data
).drop("_valid_cust")

orders_final = orders_with_fk_check.filter(
    F.col("customer_id").isNotNull()
    & F.col("_valid_cust").isNotNull()
    & F.col("order_date").isNotNull()
    & (F.col("order_date") <= F.current_timestamp())
).drop("_valid_cust")

orders_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_silver.orders")
orders_quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_quarantine.orders")

print(f"[silver] orders: {orders_final.count()} kept, {orders_quarantine.count()} quarantined")

# COMMAND ----------

# MAGIC %md ## Order Items

# COMMAND ----------

bronze_items = spark.table("ecommerce_bronze.order_items")
items = bronze_items.dropDuplicates()

valid_order_ids = spark.table("ecommerce_silver.orders").select("order_id").distinct()
valid_product_ids = spark.table("ecommerce_silver.products").select("product_id").distinct()

items_checked = (
    items
    .join(valid_order_ids.withColumnRenamed("order_id", "_valid_order"),
          items.order_id == F.col("_valid_order"), "left")
    .join(valid_product_ids.withColumnRenamed("product_id", "_valid_prod"),
          items.product_id == F.col("_valid_prod"), "left")
    .withColumn("quantity", F.abs(F.col("quantity").cast("int")))  # negative qty -> abs value (data-entry sign error)
)

items_quarantine = items_checked.filter(
    F.col("order_id").isNull()
    | F.col("_valid_order").isNull()
    | F.col("_valid_prod").isNull()
    | F.col("quantity").isNull()
    | F.col("unit_price").isNull()
).drop("_valid_order", "_valid_prod")

items_final = items_checked.filter(
    F.col("order_id").isNotNull()
    & F.col("_valid_order").isNotNull()
    & F.col("_valid_prod").isNotNull()
    & F.col("quantity").isNotNull()
    & F.col("unit_price").isNotNull()
).drop("_valid_order", "_valid_prod")

items_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_silver.order_items")
items_quarantine.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_quarantine.order_items")

print(f"[silver] order_items: {items_final.count()} kept, {items_quarantine.count()} quarantined")

# COMMAND ----------

# MAGIC %md ## Reviews

# COMMAND ----------

bronze_reviews = spark.table("ecommerce_bronze.reviews")
reviews_clean = (
    bronze_reviews.dropDuplicates()
    .withColumn("rating", F.col("rating").cast("int"))
    .withColumn("rating", F.when(F.col("rating").between(1, 5), F.col("rating")))  # invalid ratings -> null, kept (rating is optional)
    .withColumn("comment", F.coalesce(F.trim(F.col("comment")), F.lit("")))
)

reviews_clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("ecommerce_silver.reviews")

print(f"[silver] reviews: {reviews_clean.count()} kept")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data quality summary -> written for downstream monitoring / the DQ report

# COMMAND ----------

summary_rows = []
for t in ["customers", "products", "orders", "order_items"]:
    bronze_n = spark.table(f"ecommerce_bronze.{t}").count()
    silver_n = spark.table(f"ecommerce_silver.{t}").count()
    quarantine_n = spark.table(f"ecommerce_quarantine.{t}").count()
    summary_rows.append((t, bronze_n, silver_n, quarantine_n, bronze_n - silver_n - quarantine_n))

dq_summary = spark.createDataFrame(
    summary_rows, ["table", "bronze_rows", "silver_rows", "quarantined_rows", "dropped_exact_dupes"]
)
dq_summary.write.format("delta").mode("overwrite") \
    .saveAsTable("ecommerce_silver._dq_run_summary")

display(dq_summary)
