# Interview Prep — E-Commerce S3 → Databricks → Snowflake → dbt Pipeline

Q&A written from the perspective of explaining this project in a
data-engineer interview or a team lead walkthrough. All numbers are pulled
directly from `docs/data_quality_report.md`.

---

**Q1. Walk me through the architecture.**
Raw CSVs land in an S3 bucket (simulating nightly exports from upstream
OLTP/CRM systems). Databricks ingests them untouched into a Bronze Delta
layer with lineage columns, then a Silver notebook deduplicates, standardizes,
null-handles, and referentially validates the data, routing anything that
fails a rule to a quarantine layer instead of dropping it. A Gold layer
builds business-level aggregates. Gold and Silver are unloaded as Parquet to
S3, `COPY INTO`'d into Snowflake's RAW schema, and dbt builds a staging →
marts layer on top with tests, docs, and lineage. See `docs/architecture.md`
for the full diagram.

**Q2. How many null values did you find, and how did you handle them?**
Across the five raw tables: 2,670 nulls in customers (5,150 rows), 308 in
products (800 rows), 1,137 in orders (20,300 rows), 2,327 in order_items
(60,598 rows), and 3,764 in reviews (8,000 rows). I didn't apply one
blanket rule — I made a column-by-column decision documented in the data
quality report. For example, `loyalty_tier` null just means "not enrolled,"
so I impute `"standard"`. But `unit_price` null on a product is a real data
problem I can't safely guess, so that row goes to quarantine instead of
being reported on. The full table of decisions and reasoning is in
`docs/data_quality_report.md` section 2.

**Q3. How did you handle duplicates?**
Two different kinds, handled differently: (1) exact full-row duplicates
(likely retried writes / re-delivered events) — I just drop these, 100 in
customers, 300 in orders, 599 in order_items. (2) Duplicate primary keys
with *different* values per row (simulating an out-of-order CDC update) —
I collapse these by keeping the most recent row by ingestion timestamp,
rather than arbitrarily picking one or erroring out.

**Q4. What did the data look like after cleaning — what's the output?**
| Table | Raw | Clean (Silver) | Quarantined | % quarantined |
|---|---:|---:|---:|---:|
| customers | 5,150 | 4,753 | 247 | 4.9% |
| products | 800 | 769 | 31 | 3.9% |
| orders | 20,300 | 18,836 | 1,164 | 5.8% |
| order_items | 60,598 | 52,020 | 7,979 | 13.2% |

`order_items` has the highest quarantine rate because it's the most
downstream table — it inherits quarantined orders/products via foreign key
checks *on top of* its own null quantity/price issues. That's a good
illustration of error propagation in a star schema and why I run the
referential checks in dependency order.

**Q5. What did you find in the data analysis / what business value did the marts deliver?**
Four marts, each tied to a specific stakeholder problem (details in
`docs/business_problems_solved.md`):
- `mart_daily_sales` — a single trusted daily revenue/AOV number (excludes
  cancelled/refunded orders), cross-checked against the fact table with a
  dbt reconciliation test so it can never silently drift.
- `mart_category_performance` — net revenue, returned revenue, and return
  rate % per category, for spotting quality problems by category.
- `mart_customer_ltv` / `dim_customers` — customer segmentation into
  active/at-risk/churned (90/180-day recency thresholds) plus an
  order-frequency quartile, directly usable for win-back campaign targeting.
- `dim_products.is_stockout_active_sku` — flags products marked sellable
  with zero stock, a direct fix for failed checkouts.

**Q6. Why split work between Databricks and Snowflake instead of doing everything in one?**
Databricks/Spark is the right tool for large-scale, messy raw data cleanup —
dedup, parsing, referential checks at volume. Snowflake is the governed
system of record for BI — RBAC, column masking, and cheap elastic compute
for many concurrent analyst queries. dbt then owns the *business logic*
layer (metric definitions, dimensional modeling) on top of already-clean
data, version-controlled and tested, so every dashboard that queries MARTS
gets the same numbers.

**Q7. How do you know the pipeline is actually catching bad data, not just hoping it does?**
Two independent layers of testing: (1) `databricks/data_quality_checks.py`
is a hard gate after Silver load — it runs completeness, uniqueness,
validity, referential-integrity, and freshness checks and raises an
exception (failing the job, blocking the Snowflake export) if anything
fails. (2) dbt re-asserts the same invariants a second time on the
Snowflake side (`schema.yml` tests + a custom `no_future_dates` generic
test + two singular reconciliation tests), so a regression in the
Databricks logic still gets caught before reaching the marts analysts query.

**Q8. What governance controls are in place?**
PII columns (`email`, `phone`) are tagged and masked with Snowflake
dynamic masking policies so only the `ECOM_ADMIN` role sees unmasked
values — everyone else, including BI tools, sees redacted values. RBAC is
scoped by schema: the loader role can only write RAW, the dbt role can
write STAGING/MARTS but only read RAW, and the analyst role can only read
MARTS. Full detail in `docs/data_governance.md`.

**Q9. What would you do differently at real production scale / with more time?**
- Move from full-table overwrites in Silver/Gold to incremental
  (merge/upsert) processing keyed on `_ingested_at` watermarks.
- Add a proper dead-letter/alerting pipeline off the quarantine tables
  (currently just a table a steward has to query manually).
- Add Great Expectations or Databricks Lakehouse Monitoring for
  statistical drift detection (e.g. sudden change in null rate), not just
  static threshold checks.
- Partition Bronze/Silver tables by ingestion date for cost control at
  scale.

**Q10. What was the trickiest data quality issue and how did you find it?**
The order_items negative-quantity issue — profiling raw counts alone
wouldn't catch it (it's a valid integer, not a null). I found it by adding
a range check (`quantity >= 0`) during the initial data profiling pass,
which is why I'd always recommend combining null/duplicate profiling with
basic distribution/range checks rather than treating "data quality" as
just a null-counting exercise.
