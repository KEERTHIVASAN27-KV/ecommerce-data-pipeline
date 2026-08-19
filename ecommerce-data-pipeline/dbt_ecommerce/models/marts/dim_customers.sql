{{ config(materialized='table', post_hook=[
  "alter table {{ this }} modify column email set masking policy ECOM_DB.RAW.EMAIL_MASK",
  "alter table {{ this }} modify column phone set masking policy ECOM_DB.RAW.PHONE_MASK"
]) }}

with customers as (
    select * from {{ ref('stg_customers') }}
),

order_stats as (
    select
        customer_id,
        count(distinct order_id)                       as lifetime_orders,
        sum(case when order_status in ('delivered','shipped','placed')
                 then 1 else 0 end)                     as completed_orders,
        min(order_date)                                 as first_order_date,
        max(order_date)                                 as last_order_date
    from {{ ref('stg_orders') }}
    group by 1
)

select
    c.customer_id,
    c.customer_name,
    c.email,
    c.phone,
    c.country_code,
    c.loyalty_tier,
    c.signup_date,
    coalesce(o.lifetime_orders, 0)   as lifetime_orders,
    coalesce(o.completed_orders, 0)  as completed_orders,
    o.first_order_date,
    o.last_order_date,
    case
        when o.last_order_date is null then 'never_ordered'
        when o.last_order_date < dateadd('day', -180, current_date()) then 'churned'
        when o.last_order_date < dateadd('day', -90, current_date())  then 'at_risk'
        else 'active'
    end as customer_status
from customers c
left join order_stats o on c.customer_id = o.customer_id
