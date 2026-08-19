-- ============================================================================
-- 01_create_warehouse_db_schema.sql
-- Sets up the compute + storage containers for the ecommerce analytics stack.
-- Run as SYSADMIN.
-- ============================================================================

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS ECOM_ETL_WH
  WAREHOUSE_SIZE = 'SMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Warehouse for Databricks->Snowflake loads and dbt runs';

CREATE WAREHOUSE IF NOT EXISTS ECOM_BI_WH
  WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND = 300
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Warehouse for BI tools / analyst ad-hoc queries';

CREATE DATABASE IF NOT EXISTS ECOM_DB
  COMMENT = 'E-commerce analytics database - raw, staging and marts';

-- RAW = landing zone for data unloaded from Databricks Gold/Silver (Parquet on S3)
CREATE SCHEMA IF NOT EXISTS ECOM_DB.RAW
  COMMENT = 'Loaded as-is from Databricks export, 1:1 with silver/gold Delta tables';

-- STAGING / MARTS are owned and materialized by dbt (see dbt_ecommerce/dbt_project.yml)
CREATE SCHEMA IF NOT EXISTS ECOM_DB.STAGING
  COMMENT = 'dbt staging models - light renaming/casting on top of RAW';

CREATE SCHEMA IF NOT EXISTS ECOM_DB.MARTS
  COMMENT = 'dbt mart models - business-ready dims/facts for BI';

CREATE SCHEMA IF NOT EXISTS ECOM_DB.AUDIT
  COMMENT = 'Data quality run logs, dbt test results, pipeline metadata';
