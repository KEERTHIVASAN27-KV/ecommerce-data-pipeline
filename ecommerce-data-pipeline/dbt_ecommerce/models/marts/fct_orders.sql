{{ config(materialized='table') }}

-- Grain: one row per order line item (the finest grain fact table; roll up
-- for order- or customer-level analysis).

select
    oi.order_item_id,
    oi.order_id,
    o.customer_id,
    oi.product_id,
    p.category,
    o.order_date,
    date_trunc('day', o.order_date)   as order_day,
    o.order_status,
    o.payment_method,
    oi.quantity,
    oi.unit_price,
    oi.line_amount
from {{ ref('stg_order_items') }} oi
join {{ ref('stg_orders') }} o      on oi.order_id = o.order_id
join {{ ref('stg_products') }} p    on oi.product_id = p.product_id
