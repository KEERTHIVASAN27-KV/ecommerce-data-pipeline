# Business Problems This Pipeline Solves

Each mart maps to a specific stakeholder ask — the point of building marts
instead of letting analysts query raw tables is that the business logic
(what counts as revenue, how churn is defined, etc.) is defined **once**,
tested, and reused everywhere.

## 1. "Finance can't get a trustworthy daily revenue number"
**Problem:** Revenue numbers differed between two dashboards because one
included cancelled orders and the other didn't; nobody could say which was
right.
**Solution:** `mart_daily_sales` defines revenue once — excludes
`cancelled`/`refunded` orders — and is tested (`assert_order_items_sum_matches_daily_sales.sql`)
to reconcile against the underlying fact table on every run.
**Output:** daily orders, unique customers, gross revenue, and average
order value, ready to plug into the weekly ops review deck.

## 2. "Category managers don't know which categories are over-returning"
**Problem:** Return rate was only visible per-order, not rolled up by
category, so nobody could tell if a specific category had a quality issue.
**Solution:** `mart_category_performance` computes net revenue, returned
revenue, and return-rate % per category.
**Finding on this dataset:** categories with more line items generally
also carried a higher absolute returned-revenue figure — since order
status is randomly distributed in this synthetic set, the mart demonstrates
the *calculation*, and on real data would immediately surface any category
whose return rate is a statistical outlier versus the rest.

## 3. "Marketing wants to target win-back campaigns but has no segmentation"
**Problem:** No systematic way to know which customers were active,
at-risk, or churned, or to rank them by order frequency.
**Solution:** `dim_customers` computes a `customer_status` (`active` /
`at_risk` / `churned` / `never_ordered`) based on recency of last order
(90/180-day thresholds), and `mart_customer_ltv` adds an order-frequency
quartile via `ntile(4)`.
**Output:** a ready-to-filter customer list for the win-back campaign —
e.g. `where customer_status = 'at_risk' and order_frequency_quartile = 1`
targets high-value customers who are about to churn.

## 4. "We don't trust the raw data enough to report on it"
**Problem:** Upstream systems send duplicates, nulls, orphaned foreign
keys, and occasional negative quantities/prices — reporting directly off
raw exports produced inconsistent, sometimes impossible numbers (e.g.
negative revenue lines).
**Solution:** The full Databricks bronze→silver→gold pipeline + dbt test
suite (see `docs/data_quality_report.md`). Bad records are quarantined
with full lineage rather than silently dropped or guessed at.
**Output:** ~4.9–13.2% of raw rows per table were quarantined rather than
reported on (see the data quality report for the exact breakdown) — a
concrete, defensible number to give stakeholders when they ask "how much
of our data can we actually trust."

## 5. "Product team wants to know what's out of stock but still marked sellable"
**Problem:** Storefront occasionally showed "in stock" products that had
zero inventory, causing failed checkouts.
**Solution:** `dim_products.is_stockout_active_sku` flags any product with
`stock_qty = 0` and `is_active = true` — an actionable list the catalog
team can react to directly.
