# Data Governance

## 1. Data classification & PII handling

| Field | Classification | Handling |
|---|---|---|
| `customers.email` | PII — High | Masked (`ECOM_DB.RAW.EMAIL_MASK`) for every role except `ECOM_ADMIN`; tagged `PII_HIGH` via Snowflake object tagging |
| `customers.phone` | PII — High | Masked (`ECOM_DB.RAW.PHONE_MASK`); tagged `PII_HIGH` |
| `customers.full_name` | PII — Medium | Tagged `PII_MEDIUM`; not masked (needed for support workflows) but access-logged |
| `customers.country` | Non-PII | Open |
| Order/product/review data | Non-PII | Open |

Masking policies are applied at the column level in Snowflake
(`snowflake/05_grants_governance.sql`) and re-applied on the dbt-built
`dim_customers` mart via a `post_hook`, so masking survives every dbt run
regardless of materialization.

## 2. Role-based access control (RBAC)

| Role | Scope | Used by |
|---|---|---|
| `ECOM_LOADER` | INSERT/SELECT on `RAW` schema only | Databricks/orchestrator service account (Snowflake `COPY INTO`) |
| `ECOM_DBT_TRANSFORMER` | SELECT on `RAW`; full control on `STAGING`, `MARTS`, `AUDIT` | dbt Cloud / CI service account |
| `ECOM_ANALYST` | SELECT on `MARTS` only, PII masked | BI tools (Tableau/Looker), analysts |
| `ECOM_ADMIN` | Full access, sees unmasked PII | Data engineering team |

Principle applied: **least privilege + schema-level blast radius**. No role
other than `ECOM_ADMIN` can read `RAW` or `STAGING` directly — analysts only
ever see governed, tested `MARTS` tables.

## 3. Data quality as a governance control

Data quality is not just an engineering nicety here — it's the mechanism
that enforces governance:
- Records that fail validity/completeness rules are **quarantined, not
  deleted**, preserving an audit trail and giving data stewards a place to
  investigate root cause with the source system owner.
- The Databricks `data_quality_checks.py` gate blocks bad data from ever
  reaching Snowflake — governance is enforced *before* the data enters the
  governed zone, not after.
- dbt tests (`schema.yml` + custom tests) re-assert the same invariants a
  second time, so a change in the Databricks logic that reintroduces bad
  data still gets caught before it reaches `MARTS`.

## 4. Lineage & auditability

- Every Bronze row carries `_ingested_at`, `_source_file`, and
  `_ingestion_batch_date` — full lineage back to the exact file and load run.
- `ecommerce_silver._dq_run_summary` (Delta table) logs bronze/silver/quarantine
  row counts for every run, so quality trends over time are queryable, not
  just point-in-time.
- `ECOM_DB.AUDIT.LOAD_LOG` records every Snowflake `COPY INTO` execution.
- dbt's built-in `run_results.json` + `manifest.json` (generated on every
  `dbt build`) provide model-level lineage and test-pass history; `dbt docs
  generate` publishes an interactive lineage graph for the team.

## 5. Credential handling

- Snowflake stage authentication uses a **Storage Integration** (IAM role
  trust relationship), never raw AWS access keys embedded in SQL.
- dbt production runs authenticate with **key-pair auth** via environment
  variables injected by CI secrets — never a username/password in
  `profiles.yml` (see `dbt_ecommerce/profiles_example.yml`, which is a
  template only, no real secrets committed).
- Interactive/dev dbt runs use Snowflake SSO (`authenticator: externalbrowser`).

## 6. Data retention & quarantine review

- Quarantined records are retained for 90 days for investigation, then
  purged unless a steward has flagged them for extended hold.
- A weekly job (not included in this project scope, noted here as the next
  step) should summarize quarantine volume by table/reason and route to the
  owning source-system team — turning data quality issues into a feedback
  loop instead of a one-way filter.
