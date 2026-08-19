{{ config(materialized='view') }}

with source as (
    select * from {{ source('ecom_raw', 'products') }}
),

renamed as (
    select
        product_id,
        product_name,
        initcap(trim(category)) as category,
        unit_price,
        coalesce(stock_qty, 0)  as stock_qty,
        coalesce(is_active, true) as is_active,
        _loaded_at
    from source
)

select * from renamed
