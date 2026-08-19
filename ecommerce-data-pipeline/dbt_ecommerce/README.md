# dbt_ecommerce

dbt project for the business-logic layer of the e-commerce pipeline, built
on top of already-cleaned data in Snowflake's `ECOM_DB.RAW` schema (cleaned
upstream by the Databricks silver notebook).

## Layers

- `models/staging/` — 1:1 views on RAW sources, light renaming/casting only
- `models/marts/` — dimensional model (`dim_customers`, `dim_products`,
  `fct_orders`) plus business-facing marts (`mart_daily_sales`,
  `mart_category_performance`, `mart_customer_ltv`)

## Commands

```bash
dbt deps
dbt build            # run models + tests
dbt test             # tests only
dbt docs generate && dbt docs serve   # lineage graph + column docs
```

## Testing strategy

- Generic tests (`unique`, `not_null`, `relationships`, `accepted_values`,
  `dbt_utils.accepted_range`) on every primary key and every business-critical
  column, defined in each folder's `schema.yml`.
- One custom generic test: `macros/no_future_dates.sql`.
- Two singular reconciliation tests in `tests/` that cross-check aggregated
  marts against the underlying fact table so aggregation bugs surface
  immediately.
