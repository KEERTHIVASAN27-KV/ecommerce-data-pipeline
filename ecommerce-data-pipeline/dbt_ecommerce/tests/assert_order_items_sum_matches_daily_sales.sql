-- Singular test: cross-checks that mart_daily_sales totals reconcile with
-- the underlying fact table (catches aggregation bugs / double counting).

with fact_total as (
    select sum(line_amount) as total
    from {{ ref('fct_orders') }}
    where order_status not in ('cancelled', 'refunded')
),
mart_total as (
    select sum(gross_revenue) as total
    from {{ ref('mart_daily_sales') }}
)
select f.total as fact_total, m.total as mart_total
from fact_total f, mart_total m
where abs(f.total - m.total) > 0.01
