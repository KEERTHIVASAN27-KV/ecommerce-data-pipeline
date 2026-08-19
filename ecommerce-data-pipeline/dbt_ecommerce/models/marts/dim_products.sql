{{ config(materialized='table') }}

with products as (
    select * from {{ ref('stg_products') }}
),

sales as (
    select
        product_id,
        sum(quantity)      as units_sold,
        sum(line_amount)   as gross_revenue
    from {{ ref('stg_order_items') }}
    group by 1
)

select
    p.product_id,
    p.product_name,
    p.category,
    p.unit_price,
    p.stock_qty,
    p.is_active,
    coalesce(s.units_sold, 0)    as lifetime_units_sold,
    coalesce(s.gross_revenue, 0) as lifetime_gross_revenue,
    case when p.stock_qty = 0 and p.is_active then true else false end as is_stockout_active_sku
from products p
left join sales s on p.product_id = s.product_id
