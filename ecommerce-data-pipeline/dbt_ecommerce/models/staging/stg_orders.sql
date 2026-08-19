{{ config(materialized='view') }}

with source as (
    select * from {{ source('ecom_raw', 'orders') }}
),

renamed as (
    select
        order_id,
        customer_id,
        order_date,
        order_status,
        coalesce(payment_method, 'unknown') as payment_method,
        _loaded_at
    from source
    -- defensive filter: even though Databricks silver already excludes these,
    -- dbt tests below re-assert it so a schema/pipeline change surfaces here too
    where order_date >= '{{ var("min_valid_order_date") }}'
)

select * from renamed
