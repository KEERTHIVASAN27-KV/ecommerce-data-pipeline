-- ============================================================================
-- 04_copy_into_raw.sql
-- Loads Parquet unloaded by Databricks (databricks/03_gold_aggregation.py)
-- into RAW.*. Triggered by the orchestrator (Airflow/Databricks Workflow)
-- immediately after the gold export step succeeds.
-- ============================================================================

USE WAREHOUSE ECOM_ETL_WH;
USE DATABASE ECOM_DB;
USE SCHEMA RAW;

COPY INTO RAW.CUSTOMERS (customer_id, full_name, email, phone, country, signup_date, loyalty_tier)
FROM (
    SELECT $1:customer_id, $1:full_name, $1:email, $1:phone,
           $1:country, $1:signup_date::DATE, $1:loyalty_tier
    FROM @ECOM_DB.RAW.CURATED_STAGE/silver_customers/
)
FILE_FORMAT = (FORMAT_NAME = ECOM_DB.RAW.PARQUET_FORMAT)
ON_ERROR = 'ABORT_STATEMENT'
PURGE = FALSE;

COPY INTO RAW.PRODUCTS (product_id, product_name, category, unit_price, stock_qty, is_active)
FROM (
    SELECT $1:product_id, $1:product_name, $1:category,
           $1:unit_price::NUMBER(10,2), $1:stock_qty::NUMBER, $1:is_active::BOOLEAN
    FROM @ECOM_DB.RAW.CURATED_STAGE/silver_products/
)
FILE_FORMAT = (FORMAT_NAME = ECOM_DB.RAW.PARQUET_FORMAT)
ON_ERROR = 'ABORT_STATEMENT'
PURGE = FALSE;

COPY INTO RAW.ORDERS (order_id, customer_id, order_date, order_status, payment_method)
FROM (
    SELECT $1:order_id, $1:customer_id, $1:order_date::TIMESTAMP_NTZ,
           $1:order_status, $1:payment_method
    FROM @ECOM_DB.RAW.CURATED_STAGE/silver_orders/
)
FILE_FORMAT = (FORMAT_NAME = ECOM_DB.RAW.PARQUET_FORMAT)
ON_ERROR = 'ABORT_STATEMENT'
PURGE = FALSE;

COPY INTO RAW.ORDER_ITEMS (order_item_id, order_id, product_id, quantity, unit_price)
FROM (
    SELECT $1:order_item_id, $1:order_id, $1:product_id,
           $1:quantity::NUMBER, $1:unit_price::NUMBER(10,2)
    FROM @ECOM_DB.RAW.CURATED_STAGE/silver_order_items/
)
FILE_FORMAT = (FORMAT_NAME = ECOM_DB.RAW.PARQUET_FORMAT)
ON_ERROR = 'ABORT_STATEMENT'
PURGE = FALSE;

COPY INTO RAW.REVIEWS (review_id, order_id, rating, comment, review_date)
FROM (
    SELECT $1:review_id, $1:order_id, $1:rating::NUMBER(1,0),
           $1:comment, $1:review_date::DATE
    FROM @ECOM_DB.RAW.CURATED_STAGE/silver_reviews/
)
FILE_FORMAT = (FORMAT_NAME = ECOM_DB.RAW.PARQUET_FORMAT)
ON_ERROR = 'ABORT_STATEMENT'
PURGE = FALSE;

-- Log the load for the audit trail
INSERT INTO ECOM_DB.AUDIT.LOAD_LOG (table_name, rows_loaded, loaded_at)
SELECT 'RAW.CUSTOMERS+PRODUCTS+ORDERS+ORDER_ITEMS+REVIEWS', NULL, CURRENT_TIMESTAMP();
