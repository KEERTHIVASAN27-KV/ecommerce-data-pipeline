# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze Ingestion
# MAGIC **Layer:** Bronze (raw, append-only)
# MAGIC **Source:** `s3://ecom-raw-landing/ecommerce/` (CSV files dropped by upstream nightly export jobs)
# MAGIC **Target:** `ecommerce_bronze.*` Delta tables
# MAGIC
# MAGIC This notebook is intentionally "dumb" - it does NOT clean anything. Bronze
# MAGIC preserves the raw source exactly as received (including duplicates and
# MAGIC nulls) plus ingestion metadata, so we can always replay/re-derive Silver
# MAGIC if cleaning logic changes.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("s3_bucket", "s3://ecom-raw-landing/ecommerce", "Landing bucket path")
dbutils.widgets.text("run_date", "", "Run date (YYYY-MM-DD, blank = today)")

s3_bucket = dbutils.widgets.get("s3_bucket")
run_date = dbutils.widgets.get("run_date") or None

spark.sql("CREATE DATABASE IF NOT EXISTS ecommerce_bronze")

# COMMAND ----------

TABLES = ["customers", "products", "orders", "order_items", "reviews"]

def ingest_bronze(table_name: str):
    src_path = f"{s3_bucket}/{table_name}_raw.csv"

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(src_path)
    )

    # Add ingestion / lineage metadata - never mutate source columns here
    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.input_file_name())
          .withColumn("_ingestion_batch_date", F.lit(run_date or F.current_date()))
    )

    (
        df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(f"ecommerce_bronze.{table_name}")
    )

    cnt = df.count()
    print(f"[bronze] {table_name}: {cnt} rows ingested from {src_path}")
    return cnt

# COMMAND ----------

row_counts = {}
for t in TABLES:
    row_counts[t] = ingest_bronze(t)

display(spark.createDataFrame(list(row_counts.items()), ["table", "rows_ingested"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze sanity checks
# MAGIC We do NOT fail the job here on dirty data - Bronze is meant to accept it.
# MAGIC We only assert the pipeline plumbing itself is healthy (file readable,
# MAGIC expected columns present, non-zero row count).

# COMMAND ----------

EXPECTED_COLUMNS = {
    "customers": {"customer_id", "full_name", "email", "phone", "country", "signup_date", "loyalty_tier"},
    "products": {"product_id", "product_name", "category", "unit_price", "stock_qty", "is_active"},
    "orders": {"order_id", "customer_id", "order_date", "order_status", "payment_method"},
    "order_items": {"order_item_id", "order_id", "product_id", "quantity", "unit_price"},
    "reviews": {"review_id", "order_id", "rating", "comment", "review_date"},
}

for t in TABLES:
    cols = set(spark.table(f"ecommerce_bronze.{t}").columns)
    missing = EXPECTED_COLUMNS[t] - cols
    assert not missing, f"Bronze schema drift detected in {t}: missing {missing}"
    assert row_counts[t] > 0, f"Bronze load produced 0 rows for {t} - failing job"

print("Bronze ingestion checks passed.")
