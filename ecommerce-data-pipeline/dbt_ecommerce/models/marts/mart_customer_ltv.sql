{{ config(materialized='table') }}

-- Business problem: "Marketing wants to segment customers by lifetime value
-- and churn risk to target win-back campaigns." (see docs/business_problems_solved.md #3)

select
    customer_id,
    customer_name,
    country_code,
    loyalty_tier,
    customer_status,
    lifetime_orders,
    completed_orders,
    first_order_date,
    last_order_date,
    datediff('day', first_order_date, last_order_date) as customer_tenure_days,
    ntile(4) over (order by lifetime_orders desc) as order_frequency_quartile
from {{ ref('dim_customers') }}
where lifetime_orders > 0
