"""
generate_raw_data.py
---------------------
Generates synthetic, INTENTIONALLY DIRTY e-commerce data to simulate what
typically lands in a raw S3 zone from upstream OLTP systems / event streams:
    - customers.csv        (from a Postgres CRM export)
    - products.csv          (from a product catalog service)
    - orders.csv             (from the checkout/order service)
    - order_items.csv        (order line items)
    - reviews.csv             (from the reviews microservice, late-arriving)

Dirty data injected on purpose:
    - NULL / missing values in key business columns
    - full-row duplicates (re-delivered events, retried writes)
    - duplicate primary keys with conflicting values (CDC upsert artifacts)
    - inconsistent casing / whitespace in categorical + email fields
    - invalid emails, negative prices/quantities, future dates
    - orphan foreign keys (order_items referencing a deleted order/product)
    - mixed date formats

Run:  python scripts/generate_raw_data.py
Output: data/raw/*.csv  and  data/raw/_generation_stats.json
"""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

OUT = Path(__file__).resolve().parents[1] / "data" / "raw"
OUT.mkdir(parents=True, exist_ok=True)

N_CUSTOMERS = 5000
N_PRODUCTS = 800
N_ORDERS = 20000
CATEGORIES = ["Electronics", "Home & Kitchen", "Apparel", "Beauty",
              "Sports", "Books", "Toys", "Grocery", "Automotive", "Office"]
PAYMENT_METHODS = ["credit_card", "paypal", "gift_card", "debit_card", "upi"]
ORDER_STATUSES = ["placed", "shipped", "delivered", "cancelled", "returned", "refunded"]
COUNTRIES = ["US", "IN", "GB", "CA", "AU", "DE", "FR", "SG"]

stats = {}

# ----------------------------------------------------------------------
# 1. CUSTOMERS
# ----------------------------------------------------------------------
customers = []
for i in range(1, N_CUSTOMERS + 1):
    cid = f"CUST{i:06d}"
    name = fake.name()
    email = fake.email()

    # inject dirty email formats (10%)
    if random.random() < 0.10:
        variant = random.choice(["upper", "spaces", "invalid", "missing"])
        if variant == "upper":
            email = email.upper()
        elif variant == "spaces":
            email = f"  {email}  "
        elif variant == "invalid":
            email = email.split("@")[0] + "AT" + email.split("@")[1]
        elif variant == "missing":
            email = None

    phone = fake.phone_number()
    if random.random() < 0.08:
        phone = None

    country = random.choice(COUNTRIES)
    signup_date = fake.date_between(start_date="-4y", end_date="today")
    if random.random() < 0.03:
        signup_date = None

    # some rows use different date formats to mimic multiple source systems
    if signup_date and random.random() < 0.15:
        signup_str = signup_date.strftime("%d/%m/%Y")
    else:
        signup_str = signup_date.isoformat() if signup_date else ""

    row = {
        "customer_id": cid,
        "full_name": name if random.random() > 0.02 else None,
        "email": email,
        "phone": phone,
        "country": country if random.random() > 0.04 else None,
        "signup_date": signup_str,
        "loyalty_tier": random.choice(["bronze", "silver", "gold", "platinum", None, None]),
    }
    customers.append(row)

# inject exact-duplicate customer rows (re-sent CDC events) ~2%
dupes = random.sample(customers, int(N_CUSTOMERS * 0.02))
customers.extend(dupes)

# inject duplicate customer_id with DIFFERENT attribute values (late update
# arrived out of order) ~1%
conflict_ids = random.sample(range(1, N_CUSTOMERS + 1), int(N_CUSTOMERS * 0.01))
for i in conflict_ids:
    cid = f"CUST{i:06d}"
    customers.append({
        "customer_id": cid,
        "full_name": fake.name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "country": random.choice(COUNTRIES),
        "signup_date": fake.date_between(start_date="-4y", end_date="today").isoformat(),
        "loyalty_tier": random.choice(["bronze", "silver", "gold", "platinum"]),
    })

random.shuffle(customers)
stats["customers"] = {
    "total_rows_generated": len(customers),
    "unique_customer_ids": N_CUSTOMERS,
    "exact_duplicate_rows_injected": len(dupes),
    "conflicting_duplicate_ids_injected": len(conflict_ids),
    "null_email_pct_target": 0.02,
    "null_phone_pct_target": 0.08,
}

with open(OUT / "customers_raw.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(customers[0].keys()))
    w.writeheader()
    for r in customers:
        w.writerow(r)

# ----------------------------------------------------------------------
# 2. PRODUCTS
# ----------------------------------------------------------------------
products = []
for i in range(1, N_PRODUCTS + 1):
    pid = f"PROD{i:05d}"
    category = random.choice(CATEGORIES)
    if random.random() < 0.15:
        # inconsistent casing/whitespace from different catalog feeds
        category = random.choice([category.upper(), category.lower(), f" {category} "])
    price = round(random.uniform(3, 1200), 2)
    if random.random() < 0.02:
        price = None
    if random.random() < 0.01:
        price = -abs(price) if price else -9.99  # data-entry error

    products.append({
        "product_id": pid,
        "product_name": fake.catch_phrase() if random.random() > 0.01 else None,
        "category": category if random.random() > 0.03 else None,
        "unit_price": price,
        "stock_qty": random.choice([random.randint(0, 500)] * 9 + [None]),
        "is_active": random.choice(["true", "false", "1", "0", None]),
    })

random.shuffle(products)
stats["products"] = {
    "total_rows_generated": len(products),
    "null_price_count_target_pct": 0.02,
    "negative_price_rows_target_pct": 0.01,
    "inconsistent_category_formatting_pct": 0.15,
}

with open(OUT / "products_raw.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(products[0].keys()))
    w.writeheader()
    for r in products:
        w.writerow(r)

# ----------------------------------------------------------------------
# 3. ORDERS
# ----------------------------------------------------------------------
orders = []
valid_customer_ids = [f"CUST{i:06d}" for i in range(1, N_CUSTOMERS + 1)]

for i in range(1, N_ORDERS + 1):
    oid = f"ORD{i:07d}"
    cust = random.choice(valid_customer_ids)
    # 0.5% orphan FK - customer purged from CRM but order retained
    if random.random() < 0.005:
        cust = f"CUST{random.randint(N_CUSTOMERS+1, N_CUSTOMERS+500):06d}"

    order_date = fake.date_time_between(start_date="-2y", end_date="now")
    # 0.3% future-dated orders (clock skew / bad test data leaking into prod)
    if random.random() < 0.003:
        order_date = datetime.now() + timedelta(days=random.randint(1, 60))

    status = random.choice(ORDER_STATUSES)
    payment = random.choice(PAYMENT_METHODS)
    if random.random() < 0.05:
        payment = None

    orders.append({
        "order_id": oid,
        "customer_id": cust if random.random() > 0.005 else None,
        "order_date": order_date.strftime("%Y-%m-%d %H:%M:%S") if random.random() > 0.1
                      else order_date.strftime("%m/%d/%Y"),
        "order_status": status,
        "payment_method": payment,
    })

dup_orders = random.sample(orders, int(N_ORDERS * 0.015))
orders.extend(dup_orders)
random.shuffle(orders)

stats["orders"] = {
    "total_rows_generated": len(orders),
    "unique_order_ids": N_ORDERS,
    "exact_duplicate_rows_injected": len(dup_orders),
    "orphan_customer_fk_pct_target": 0.005,
    "future_dated_orders_pct_target": 0.003,
    "null_payment_method_pct_target": 0.05,
}

with open(OUT / "orders_raw.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(orders[0].keys()))
    w.writeheader()
    for r in orders:
        w.writerow(r)

# ----------------------------------------------------------------------
# 4. ORDER ITEMS
# ----------------------------------------------------------------------
order_items = []
valid_order_ids = [f"ORD{i:07d}" for i in range(1, N_ORDERS + 1)]
valid_product_ids = [f"PROD{i:05d}" for i in range(1, N_PRODUCTS + 1)]

item_seq = 1
for oid in valid_order_ids:
    for _ in range(random.randint(1, 5)):
        pid = random.choice(valid_product_ids)
        # 0.4% orphan FK - product delisted after order placed
        if random.random() < 0.004:
            pid = f"PROD{random.randint(N_PRODUCTS+1, N_PRODUCTS+200):05d}"

        qty = random.randint(1, 6)
        if random.random() < 0.01:
            qty = -qty  # returns processed incorrectly as negative line qty
        if random.random() < 0.015:
            qty = None

        unit_price = round(random.uniform(3, 1200), 2)
        if random.random() < 0.02:
            unit_price = None

        order_items.append({
            "order_item_id": f"OI{item_seq:08d}",
            "order_id": oid if random.random() > 0.003 else None,
            "product_id": pid,
            "quantity": qty,
            "unit_price": unit_price,
        })
        item_seq += 1

dup_items = random.sample(order_items, int(len(order_items) * 0.01))
order_items.extend(dup_items)
random.shuffle(order_items)

stats["order_items"] = {
    "total_rows_generated": len(order_items),
    "exact_duplicate_rows_injected": len(dup_items),
    "orphan_product_fk_pct_target": 0.004,
    "null_quantity_pct_target": 0.015,
    "negative_quantity_pct_target": 0.01,
    "null_unit_price_pct_target": 0.02,
}

with open(OUT / "order_items_raw.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(order_items[0].keys()))
    w.writeheader()
    for r in order_items:
        w.writerow(r)

# ----------------------------------------------------------------------
# 5. REVIEWS  (late-arriving, loosely-coupled microservice data)
# ----------------------------------------------------------------------
reviews = []
review_id = 1
sample_orders_for_reviews = random.sample(valid_order_ids, int(N_ORDERS * 0.4))
for oid in sample_orders_for_reviews:
    rating = random.choice([1, 2, 3, 4, 5, None])
    comment = fake.sentence() if random.random() > 0.3 else None
    reviews.append({
        "review_id": f"REV{review_id:07d}",
        "order_id": oid,
        "rating": rating,
        "comment": comment,
        "review_date": fake.date_between(start_date="-2y", end_date="today").isoformat(),
    })
    review_id += 1

with open(OUT / "reviews_raw.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(reviews[0].keys()))
    w.writeheader()
    for r in reviews:
        w.writerow(r)

stats["reviews"] = {"total_rows_generated": len(reviews)}

with open(OUT / "_generation_stats.json", "w") as f:
    json.dump(stats, f, indent=2)

print("Done. Files written to", OUT)
for k, v in stats.items():
    print(k, v)
