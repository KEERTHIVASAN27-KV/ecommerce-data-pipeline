# Architecture

```
                 ┌────────────────────┐
  Upstream OLTP  │   S3 Raw Landing    │   s3://ecom-raw-landing/ecommerce/
  systems / CRM   →  (CSV, dirty,      │   *_raw.csv dropped nightly
  export jobs     │   append-only)     │
                 └─────────┬──────────┘
                            │  01_bronze_ingestion.py
                            ▼
                 ┌────────────────────┐
                 │ Databricks BRONZE   │   ecommerce_bronze.*  (Delta)
                 │ raw + lineage cols  │   as-received, never mutated
                 └─────────┬──────────┘
                            │  02_silver_cleaning.py
                            ▼
                 ┌────────────────────┐        ┌──────────────────────┐
                 │ Databricks SILVER   │──────▶ │ ecommerce_quarantine.*│
                 │ deduped, typed,     │        │ (bad rows, audit trail│
                 │ null-handled, FK-   │        │  never deleted)       │
                 │ checked             │        └──────────────────────┘
                 └─────────┬──────────┘
                            │  data_quality_checks.py  (hard gate)
                            ▼
                 ┌────────────────────┐
                 │ Databricks GOLD     │   ecommerce_gold.*
                 │ business aggregates │   order_line_facts,
                 │                     │   customer_order_summary
                 └─────────┬──────────┘
                            │  03_gold_aggregation.py -> Parquet unload
                            ▼
                 ┌────────────────────┐   s3://ecom-curated-zone/snowflake_stage/
                 │ S3 Curated Zone     │
                 └─────────┬──────────┘
                            │  COPY INTO  (snowflake/04_copy_into_raw.sql)
                            ▼
                 ┌────────────────────┐
                 │ Snowflake RAW       │   ECOM_DB.RAW.*
                 └─────────┬──────────┘
                            │  dbt run  (staging views)
                            ▼
                 ┌────────────────────┐
                 │ Snowflake STAGING   │   ECOM_DB.STAGING.stg_*
                 └─────────┬──────────┘
                            │  dbt run  (mart tables + tests)
                            ▼
                 ┌────────────────────┐
                 │ Snowflake MARTS     │   ECOM_DB.MARTS.dim_*, fct_*, mart_*
                 └─────────┬──────────┘
                            │
                            ▼
                     BI tools / analysts (ECOM_ANALYST role, PII masked)
```

## Why this split (Databricks vs Snowflake vs dbt)?

- **Databricks (Spark)** owns the heavy lifting: parsing messy CSVs,
  deduplication at scale, referential-integrity checks across large
  tables, and the bronze/silver/gold medallion pattern. This is where raw
  data quality problems get fixed once, close to the source.
- **Snowflake** is the governed warehouse of record for BI — cheap storage,
  fast elastic compute for concurrent analyst queries, native RBAC/masking
  policies, and where the business trusts the numbers.
- **dbt** owns the *business logic* layer on top of already-clean data:
  naming conventions, dimensional modeling (star schema), documented and
  tested transformations, and self-service documentation via `dbt docs`.
  Putting business logic in dbt (SQL, version-controlled, tested) rather
  than scattering it across BI-tool calculated fields is what makes metrics
  consistent across every dashboard that consumes `MARTS`.

## Orchestration

In production this pipeline is scheduled as:
1. Databricks Workflow: `01_bronze_ingestion` → `02_silver_cleaning` →
   `data_quality_checks` (gate) → `03_gold_aggregation`
2. On success, an Airflow/Databricks-Workflow task triggers the Snowflake
   `COPY INTO` scripts.
3. On success, `dbt build` runs (staging → marts → tests) via dbt Cloud or
   a CI job.

See `orchestration/databricks_workflow.json` for the actual job graph
definition used in this project.
