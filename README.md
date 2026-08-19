# E-Commerce Analytics Pipeline — S3 → Databricks → Snowflake → dbt

An end-to-end data engineering project: synthetic (intentionally dirty)
e-commerce data is generated to simulate a raw S3 landing zone, cleaned and
quality-gated in Databricks (medallion architecture), loaded into Snowflake,
and modeled into business-ready marts with dbt.

## Why this project exists

Most portfolio projects use a clean Kaggle CSV and skip straight to
dashboards. This one starts from realistically messy data — duplicates,
nulls, orphaned foreign keys, inconsistent formats, sign errors — and
builds the full pipeline a real data engineering team would build to make
it trustworthy: profiling, a documented null-handling policy, quarantine
(not silent drops), automated data quality gates, RBAC + PII masking, and
a tested dbt semantic layer on top.

## Repo layout

```
data/raw/                 Synthetic dirty CSVs (simulated S3 landing zone)
scripts/                  Data generation + profiling scripts (Python/pandas)
databricks/                PySpark notebooks: bronze -> silver -> gold + DQ gate
snowflake/                  DDL, stages, COPY INTO, RBAC + masking policies
dbt_ecommerce/             dbt project: staging views, marts, tests
docs/                       Data quality report, governance, architecture,
                             business problems solved, interview Q&A
orchestration/              Databricks Workflow job definition
```

## Pipeline stages

1. **Raw (S3 simulation)** — `scripts/generate_raw_data.py` produces
   `data/raw/*.csv` with realistic dirty-data patterns.
2. **Bronze (Databricks)** — `databricks/01_bronze_ingestion.py` loads raw
   CSVs into Delta tables as-is, with lineage metadata.
3. **Silver (Databricks)** — `databricks/02_silver_cleaning.py` dedupes,
   standardizes, applies the null-handling policy, and validates referential
   integrity, quarantining anything that fails.
4. **Data quality gate (Databricks)** — `databricks/data_quality_checks.py`
   runs completeness/uniqueness/validity/consistency/timeliness checks and
   fails the job if any check breaks its threshold.
5. **Gold (Databricks)** — `databricks/03_gold_aggregation.py` builds
   business aggregates and unloads Parquet to the Snowflake stage.
6. **Snowflake load** — `snowflake/04_copy_into_raw.sql` loads Parquet into
   `ECOM_DB.RAW`. RBAC and PII masking are set up in
   `snowflake/05_grants_governance.sql`.
7. **dbt** — `dbt_ecommerce/` builds staging views and business marts on
   top of RAW, with schema tests, a custom test, and two singular
   reconciliation tests.

## Running it locally (data generation + profiling only)

```bash
pip install -r requirements.txt
python scripts/generate_raw_data.py     # writes data/raw/*.csv
python scripts/profile_raw_data.py      # prints/writes DQ profile
python scripts/simulate_cleaning_pandas.py  # sanity-checks cleaning row counts
```

The Databricks notebooks and Snowflake/dbt scripts require an actual
Databricks workspace + Snowflake account and are meant to be read/run there
(paths like `s3://ecom-raw-landing/...` are placeholders for a real bucket).

## Docs

- [`docs/architecture.md`](docs/architecture.md) — full pipeline diagram and design rationale
- [`docs/data_quality_report.md`](docs/data_quality_report.md) — exact null/duplicate counts, cleaning rules, before/after row counts
- [`docs/data_governance.md`](docs/data_governance.md) — RBAC, PII masking, lineage, credential handling
- [`docs/business_problems_solved.md`](docs/business_problems_solved.md) — each mart mapped to a stakeholder problem
- [`docs/interview_prep_qna.md`](docs/interview_prep_qna.md) — Q&A write-up for walking through this project out loud

## Tech stack

Python (pandas, Faker) · PySpark / Databricks (Delta Lake, medallion
architecture) · Snowflake (RBAC, dynamic data masking, object tagging) ·
dbt (staging/marts, schema + custom tests, `dbt_utils`)
