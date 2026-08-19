{{ config(materialized='view') }}

with source as (
    select * from {{ source('ecom_raw', 'order_items') }}
),

renamed as (
    select
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        round(quantity * unit_price, 2) as line_amount,
        _loaded_at
    from source
)

select * from renamed
