"""
profile_raw_data.py
Quick data-profiling pass over the raw landing-zone files. This is the kind
of ad-hoc profiling a data engineer runs BEFORE writing cleaning logic, to
know exactly what they're dealing with. Output feeds docs/data_quality_report.md
"""
import json
from pathlib import Path

import pandas as pd

RAW = Path(__file__).resolve().parents[1] / "data" / "raw"
OUT = Path(__file__).resolve().parents[1] / "docs"
OUT.mkdir(exist_ok=True)

report = {}

for name in ["customers", "products", "orders", "order_items", "reviews"]:
    df = pd.read_csv(RAW / f"{name}_raw.csv")
    n_rows = len(df)
    null_counts = df.isnull().sum().to_dict()
    exact_dupes = int(df.duplicated().sum())

    pk_col = {"customers": "customer_id", "products": "product_id",
              "orders": "order_id", "order_items": "order_item_id",
              "reviews": "review_id"}[name]
    pk_dupes = int(df[pk_col].duplicated().sum()) if pk_col in df.columns else None

    report[name] = {
        "row_count": n_rows,
        "column_count": len(df.columns),
        "null_counts_by_column": {k: int(v) for k, v in null_counts.items()},
        "total_nulls": int(df.isnull().sum().sum()),
        "exact_duplicate_rows": exact_dupes,
        "duplicate_primary_keys": pk_dupes,
    }

with open(RAW / "_profile_report.json", "w") as f:
    json.dump(report, f, indent=2)

for k, v in report.items():
    print(f"\n=== {k} ===")
    print(f"rows={v['row_count']}  total_nulls={v['total_nulls']}  "
          f"exact_dupe_rows={v['exact_duplicate_rows']}  dup_pks={v['duplicate_primary_keys']}")
    for col, n in v["null_counts_by_column"].items():
        if n > 0:
            print(f"   {col}: {n} nulls ({n/v['row_count']*100:.2f}%)")
