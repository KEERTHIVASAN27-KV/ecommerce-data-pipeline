-- ============================================================================
-- 03_create_tables.sql
-- RAW schema tables. Schema mirrors the cleaned Databricks Silver/Gold output
-- (dirty raw CSVs never reach Snowflake - Databricks is the cleaning layer).
-- ============================================================================

USE DATABASE ECOM_DB;
USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS RAW.CUSTOMERS (
    customer_id      STRING NOT NULL,
    full_name        STRING,
    email            STRING NOT NULL,
    phone            STRING,
    country          STRING,
    signup_date      DATE,
    loyalty_tier     STRING,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.PRODUCTS (
    product_id       STRING NOT NULL,
    product_name     STRING NOT NULL,
    category         STRING,
    unit_price       NUMBER(10,2) NOT NULL,
    stock_qty        NUMBER(10,0),
    is_active        BOOLEAN,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.ORDERS (
    order_id         STRING NOT NULL,
    customer_id      STRING NOT NULL,
    order_date       TIMESTAMP_NTZ NOT NULL,
    order_status     STRING,
    payment_method   STRING,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.ORDER_ITEMS (
    order_item_id    STRING NOT NULL,
    order_id         STRING NOT NULL,
    product_id       STRING NOT NULL,
    quantity         NUMBER(10,0) NOT NULL,
    unit_price       NUMBER(10,2) NOT NULL,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.REVIEWS (
    review_id        STRING NOT NULL,
    order_id         STRING NOT NULL,
    rating           NUMBER(1,0),
    comment          STRING,
    review_date      DATE,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

ALTER TABLE RAW.CUSTOMERS ADD CONSTRAINT PK_CUSTOMERS PRIMARY KEY (customer_id) NOT ENFORCED;
ALTER TABLE RAW.PRODUCTS  ADD CONSTRAINT PK_PRODUCTS  PRIMARY KEY (product_id) NOT ENFORCED;
ALTER TABLE RAW.ORDERS    ADD CONSTRAINT PK_ORDERS    PRIMARY KEY (order_id) NOT ENFORCED;
ALTER TABLE RAW.ORDER_ITEMS ADD CONSTRAINT PK_ORDER_ITEMS PRIMARY KEY (order_item_id) NOT ENFORCED;

-- Snowflake constraints are informational-only (not enforced at write time),
-- so real integrity checks live in dbt tests (dbt_ecommerce/models/staging/schema.yml)
-- and in the Databricks DQ gate that runs before this table is ever loaded.
