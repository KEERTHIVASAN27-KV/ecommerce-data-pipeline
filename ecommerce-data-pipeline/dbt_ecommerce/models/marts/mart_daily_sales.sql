{{ config(materialized='table') }}

-- Business problem: "Finance needs a daily revenue/AOV trend to feed the
-- weekly ops review deck." (see docs/business_problems_solved.md #1)

select
    order_day,
    count(distinct order_id)                as orders,
    count(distinct customer_id)             as unique_customers,
    sum(line_amount)                        as gross_revenue,
    round(sum(line_amount) / nullif(count(distinct order_id), 0), 2) as avg_order_value
from {{ ref('fct_orders') }}
where order_status not in ('cancelled', 'refunded')
group by 1
order by 1
