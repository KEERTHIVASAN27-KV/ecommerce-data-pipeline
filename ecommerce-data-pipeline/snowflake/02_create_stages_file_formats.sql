-- ============================================================================
-- 02_create_stages_file_formats.sql
-- External stage pointing at the S3 curated zone Databricks writes Parquet to.
-- Uses a Storage Integration (not raw keys) - governance requirement, see
-- docs/data_governance.md section "Credential handling".
-- ============================================================================

USE ROLE SYSADMIN;
USE DATABASE ECOM_DB;
USE SCHEMA RAW;

-- Storage integration is created once by ACCOUNTADMIN (separate, privileged
-- script not included here on purpose - it embeds the AWS IAM role ARN).
-- CREATE STORAGE INTEGRATION ecom_s3_integration ... (ACCOUNTADMIN only)

CREATE FILE FORMAT IF NOT EXISTS ECOM_DB.RAW.PARQUET_FORMAT
  TYPE = PARQUET
  COMPRESSION = SNAPPY;

CREATE STAGE IF NOT EXISTS ECOM_DB.RAW.CURATED_STAGE
  URL = 's3://ecom-curated-zone/snowflake_stage/'
  STORAGE_INTEGRATION = ecom_s3_integration
  FILE_FORMAT = ECOM_DB.RAW.PARQUET_FORMAT
  COMMENT = 'Points at the Parquet files Databricks gold/silver notebooks write out';

-- Sanity check after creating the integration + stage:
-- LIST @ECOM_DB.RAW.CURATED_STAGE;
