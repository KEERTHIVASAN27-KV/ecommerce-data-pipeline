# Data Quality Report — E-Commerce Analytics Pipeline

**Author:** Data Engineering
**Pipeline:** S3 (raw landing) → Databricks (bronze/silver/gold) → Snowflake (RAW) → dbt (staging/marts)
**Dataset snapshot:** synthetic raw export, 5 source files, generated `2026-08-19`

This report documents exactly what was found in the raw landing-zone data
before cleaning, the rules applied, and the resulting row counts after
cleaning. Numbers below come straight from `scripts/profile_raw_data.py`
(profiling) and `scripts/simulate_cleaning_pandas.py` (a pandas replica of
the PySpark cleaning logic in `databricks/02_silver_cleaning.py`, used to
sanity-check exact row counts before running on a real cluster).

## 1. Raw data profile (before cleaning)

| Table | Rows | Total NULLs | Exact duplicate rows | Duplicate PKs |
|---|---:|---:|---:|---:|
| customers | 5,150 | 2,670 | 100 | 150 |
| products | 800 | 308 | 0 | 0 |
| orders | 20,300 | 1,137 | 300 | 300 |
| order_items | 60,598 | 2,327 | 599 | 599 |
| reviews | 8,000 | 3,764 | 0 | 0 |

### Null values by column

**customers** (5,150 rows)
| Column | Nulls | % |
|---|---:|---:|
| full_name | 97 | 1.88% |
| email | 121 | 2.35% |
| phone | 406 | 7.88% |
| country | 186 | 3.61% |
| signup_date | 165 | 3.20% |
| loyalty_tier | 1,695 | 32.91% |

**products** (800 rows)
| Column | Nulls | % |
|---|---:|---:|
| product_name | 11 | 1.38% |
| category | 24 | 3.00% |
| unit_price | 12 | 1.50% |
| stock_qty | 82 | 10.25% |
| is_active | 179 | 22.38% |

**orders** (20,300 rows)
| Column | Nulls | % |
|---|---:|---:|
| customer_id | 109 | 0.54% |
| payment_method | 1,028 | 5.06% |

**order_items** (60,598 rows)
| Column | Nulls | % |
|---|---:|---:|
| order_id | 187 | 0.31% |
| quantity | 912 | 1.51% |
| unit_price | 1,228 | 2.03% |

**reviews** (8,000 rows)
| Column | Nulls | % |
|---|---:|---:|
| rating | 1,358 | 16.98% |
| comment | 2,406 | 30.08% |

Other issues found during profiling (not null-related):
- **Inconsistent category casing/whitespace** in ~15% of `products.category` (`"ELECTRONICS"`, `"electronics "`, `"Electronics"` all present for the same logical category).
- **Mixed date formats** in `customers.signup_date` (`YYYY-MM-DD` vs `DD/MM/YYYY`) and `orders.order_date` (`YYYY-MM-DD HH:MM:SS` vs `MM/DD/YYYY`).
- **Invalid/malformed emails** (uppercase, leading/trailing whitespace, missing `@`).
- **Negative values**: ~1% of `products.unit_price` and ~1% of `order_items.quantity` (a returns-processing bug upstream recorded negative line quantities instead of a separate returns flag).
- **Future-dated orders**: ~0.3% of orders had `order_date` in the future (clock skew from a source system).
- **Orphan foreign keys**: ~0.5% of `orders.customer_id` and ~0.4% of `order_items.product_id` referenced records that don't exist in `customers`/`products` (deleted upstream but the child record wasn't cascaded).

## 2. Cleaning rules applied (Databricks silver layer)

| # | Rule | Rationale |
|---|---|---|
| 1 | Drop exact full-row duplicates | Re-delivered events / retried writes from the source system produce byte-identical rows |
| 2 | Collapse conflicting-PK duplicates, keep latest by `_ingested_at` | Simulates a late-arriving CDC upsert; last-write-wins |
| 3 | Trim + lowercase emails, trim + uppercase country codes, title-case categories | Standardize for joins/grouping |
| 4 | Parse both known date formats with `coalesce()` | Multiple upstream systems export different date formats |
| 5 | `quantity = abs(quantity)` | Sign-error from a known returns-processing bug, not a real negative order |
| 6 | Null-handling policy per column (below) | Never silently coerce — either impute with a documented business default, or quarantine |
| 7 | Referential integrity check against parent tables, quarantine orphans (never dropped silently) | Preserve auditability — nothing just disappears |

### Null-handling policy (column-level decisions, and why)

| Column | Policy | Reason |
|---|---|---|
| `customers.loyalty_tier` | Impute → `"standard"` | Absence means "not enrolled in a paid tier," a legitimate business state, not missing data |
| `products.is_active` | Impute → `true` | Conservative default: don't accidentally hide a sellable product from the catalog |
| `products.category` | Impute → `"Uncategorized"` | Preserve the row for revenue reporting; flag for manual catalog cleanup |
| `products.stock_qty` | Impute → `0` | Absence of a stock count is treated as "don't sell it" rather than guessing |
| `orders.payment_method` | Impute → `"unknown"` | Doesn't block revenue reporting; segments cleanly for later investigation |
| `customers.email` (null or invalid) | **Quarantine** | Email is the primary contact/marketing key — cannot be guessed |
| `products.unit_price` (null or negative) | **Quarantine** | Price cannot be safely defaulted for a priced catalog item |
| `orders.order_date` (null, unparseable, or future) | **Quarantine** | Breaks every downstream time-series aggregation |
| `order_items.quantity` / `unit_price` (null) | **Quarantine** | Directly drives revenue figures — no safe default |
| Any orphan foreign key | **Quarantine** | Preserve the record for investigation instead of silently dropping revenue-bearing data |

Quarantined rows are **never deleted** — they land in `ecommerce_quarantine.*`
Delta tables so a data steward can review, fix at the source, and
re-ingest. This is a governance requirement (see `docs/data_governance.md`).

## 3. Before / after row counts

| Table | Raw rows | After exact-dedupe | Final clean rows (silver) | Quarantined | % quarantined |
|---|---:|---:|---:|---:|---:|
| customers | 5,150 | 5,050 | 4,753 | 247 | 4.9% |
| products | 800 | 800 | 769 | 31 | 3.9% |
| orders | 20,300 | 20,000 | 18,836 | 1,164 | 5.8% |
| order_items | 60,598 | 59,999 | 52,020 | 7,979 | 13.2% |

`order_items` has the highest quarantine rate because it inherits orphaned
FKs from upstream `orders`/`products` quarantine *and* has its own null
quantity/price issues — a good example of error propagation through a
star schema, which is exactly why referential checks run in dependency
order (customers → products → orders → order_items).

## 4. Ongoing monitoring

`databricks/data_quality_checks.py` runs as a hard gate immediately after
silver load, covering five dimensions: **Completeness, Uniqueness,
Validity, Consistency (referential integrity), Timeliness**. A failing
check blocks the Snowflake export step. dbt then re-asserts the critical
invariants a second time as defense-in-depth (`dbt_ecommerce/models/staging/schema.yml`,
`.../marts/schema.yml`, plus the custom `no_future_dates` test and two
singular reconciliation tests).
