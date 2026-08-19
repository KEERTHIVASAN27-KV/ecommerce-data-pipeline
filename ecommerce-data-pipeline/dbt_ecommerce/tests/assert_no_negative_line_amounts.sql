-- Singular test: line_amount should never be negative in the fact table.
-- (Raw order_items had ~1% rows with a negative quantity due to a returns
-- bug upstream; Databricks silver takes abs(), so this should always pass -
-- if it ever fails, the sign-fix logic in 02_silver_cleaning.py regressed.)

select *
from {{ ref('fct_orders') }}
where line_amount < 0
