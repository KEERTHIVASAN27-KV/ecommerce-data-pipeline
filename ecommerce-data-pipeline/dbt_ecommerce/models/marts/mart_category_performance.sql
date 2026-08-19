{{ config(materialized='table') }}

-- Business problem: "Category managers want to know which categories are
-- growing/declining and which are over-discounted / returning heavily."
-- (see docs/business_problems_solved.md #2)

with base as (
    select
        category,
        order_status,
        line_amount,
        quantity
    from {{ ref('fct_orders') }}
)

select
    category,
    sum(case when order_status not in ('cancelled','refunded') then line_amount else 0 end) as net_revenue,
    sum(case when order_status = 'returned' then line_amount else 0 end)                     as returned_revenue,
    sum(quantity)                                                                             as units_sold,
    round(
        sum(case when order_status = 'returned' then line_amount else 0 end)
        / nullif(sum(case when order_status not in ('cancelled','refunded') then line_amount else 0 end), 0) * 100
    , 2) as return_rate_pct
from base
group by 1
order by net_revenue desc
