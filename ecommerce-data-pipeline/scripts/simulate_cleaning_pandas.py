"""
simulate_cleaning_pandas.py
Runs the SAME cleaning rules as databricks/02_silver_cleaning.py using pandas,
purely so we can print exact kept/quarantined row counts for the write-up in
docs/data_quality_report.md without needing a live Spark cluster. Logic is
kept in lockstep with the PySpark version rule-for-rule.
"""
import json
import re
from pathlib import Path

import pandas as pd

RAW = Path(__file__).resolve().parents[1] / "data" / "raw"

results = {}

# ---------------- customers ----------------
c = pd.read_csv(RAW / "customers_raw.csv")
before = len(c)
c = c.drop_duplicates()
after_exact_dupe_drop = len(c)
c = c.sort_values("customer_id").drop_duplicates(subset="customer_id", keep="last")
after_pk_collapse = len(c)

c["email"] = c["email"].apply(lambda x: str(x).strip().lower() if pd.notna(x) else None)
email_re = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
c["email_valid"] = c["email"].apply(lambda x: bool(email_re.match(x)) if isinstance(x, str) and x else False)
c["loyalty_tier"] = c["loyalty_tier"].fillna("standard")

quarantined = c[c["customer_id"].isna() | ~c["email_valid"]]
final = c[c["customer_id"].notna() & c["email_valid"]]

results["customers"] = {
    "raw_rows": before,
    "after_exact_dedupe": after_exact_dupe_drop,
    "after_conflicting_pk_collapse": after_pk_collapse,
    "final_clean_rows": len(final),
    "quarantined_rows": len(quarantined),
}

# ---------------- products ----------------
p = pd.read_csv(RAW / "products_raw.csv")
before = len(p)
p = p.drop_duplicates()
p = p.sort_values("product_id").drop_duplicates(subset="product_id", keep="last")
quarantined_p = p[p["unit_price"].isna() | (p["unit_price"] < 0) | p["product_name"].isna()]
final_p = p[p["unit_price"].notna() & (p["unit_price"] >= 0) & p["product_name"].notna()]

results["products"] = {
    "raw_rows": before,
    "final_clean_rows": len(final_p),
    "quarantined_rows": len(quarantined_p),
}

# ---------------- orders ----------------
o = pd.read_csv(RAW / "orders_raw.csv")
before = len(o)
o = o.drop_duplicates()
after_dedupe = len(o)

valid_customers = set(final["customer_id"])
o["order_date_parsed"] = pd.to_datetime(o["order_date"], errors="coerce", format="mixed")
now = pd.Timestamp.now()

quarantined_o = o[
    o["customer_id"].isna()
    | ~o["customer_id"].isin(valid_customers)
    | o["order_date_parsed"].isna()
    | (o["order_date_parsed"] > now)
]
final_o = o[
    o["customer_id"].notna()
    & o["customer_id"].isin(valid_customers)
    & o["order_date_parsed"].notna()
    & (o["order_date_parsed"] <= now)
]

results["orders"] = {
    "raw_rows": before,
    "after_exact_dedupe": after_dedupe,
    "final_clean_rows": len(final_o),
    "quarantined_rows": len(quarantined_o),
}

# ---------------- order_items ----------------
oi = pd.read_csv(RAW / "order_items_raw.csv")
before = len(oi)
oi = oi.drop_duplicates()
after_dedupe = len(oi)

valid_orders = set(final_o["order_id"])
valid_products = set(final_p["product_id"])
oi["quantity"] = oi["quantity"].abs()

quarantined_oi = oi[
    oi["order_id"].isna()
    | ~oi["order_id"].isin(valid_orders)
    | ~oi["product_id"].isin(valid_products)
    | oi["quantity"].isna()
    | oi["unit_price"].isna()
]
final_oi = oi[
    oi["order_id"].notna()
    & oi["order_id"].isin(valid_orders)
    & oi["product_id"].isin(valid_products)
    & oi["quantity"].notna()
    & oi["unit_price"].notna()
]

results["order_items"] = {
    "raw_rows": before,
    "after_exact_dedupe": after_dedupe,
    "final_clean_rows": len(final_oi),
    "quarantined_rows": len(quarantined_oi),
}

with open(RAW / "_cleaning_simulation_results.json", "w") as f:
    json.dump(results, f, indent=2)

print(json.dumps(results, indent=2))
