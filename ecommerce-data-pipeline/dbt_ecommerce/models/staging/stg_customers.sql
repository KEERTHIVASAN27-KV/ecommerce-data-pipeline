{{
  config(
    materialized='view'
  )
}}

-- Silver cleaning already happened in Databricks (see databricks/02_silver_cleaning.py).
-- This staging model does light dbt-side renaming/casting only, following the
-- "don't re-clean what's already clean, just conform naming" principle.

with source as (
    select * from {{ source('ecom_raw', 'customers') }}
),

renamed as (
    select
        customer_id,
        full_name          as customer_name,
        lower(trim(email)) as email,
        phone,
        upper(country)     as country_code,
        signup_date,
        coalesce(loyalty_tier, 'standard') as loyalty_tier,
        _loaded_at
    from source
)

select * from renamed
