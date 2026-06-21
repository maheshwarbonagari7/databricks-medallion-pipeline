"""
generate_raw.py
----------------
Creates deliberately *messy* raw data for the medallion pipeline to clean:
  - mixed-case / whitespace in categorical fields
  - some null customer_ids and quantities
  - duplicate transaction rows
  - inconsistent date formats
  - the odd negative / zero quantity

Output: ../data/raw/transactions_raw.csv  and  ../data/raw/customers_raw.csv
Seeded for reproducibility.
"""
import csv, os, random
from datetime import date, timedelta
import numpy as np

random.seed(7); np.random.seed(7)
HERE = os.path.dirname(os.path.abspath(__file__))
RAW = os.path.join(HERE, "..", "data", "raw")
os.makedirs(RAW, exist_ok=True)

REGIONS = ["North", "north", " North ", "South", "SOUTH", "Midlands", "midlands"]
CHANNELS = ["web", "Web", "WEB", "store", "Store", "app", "App"]
CATEGORIES = ["Electronics", "electronics", "Clothing", "clothing ",
              "Home", "home", "Sports", "Books"]

# ---- customers (some duplicates, mixed case regions) ----
customers = []
for cid in range(1000, 1800):
    customers.append({
        "customer_id": cid,
        "region": random.choice(REGIONS),
        "signup_date": (date(2023, 1, 1) + timedelta(days=random.randint(0, 700))).isoformat(),
    })
# inject ~20 duplicate customer rows
for _ in range(20):
    customers.append(random.choice(customers).copy())

with open(os.path.join(RAW, "customers_raw.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["customer_id", "region", "signup_date"])
    w.writeheader(); w.writerows(customers)

# ---- transactions (messy) ----
DATE_FORMATS = ["%Y-%m-%d", "%d/%m/%Y", "%Y/%m/%d"]
rows = []
tid = 900000
start = date(2024, 1, 1)
for _ in range(12000):
    tid += 1
    d = start + timedelta(days=random.randint(0, 540))
    fmt = random.choices(DATE_FORMATS, weights=[0.7, 0.2, 0.1])[0]
    qty = random.choices([1, 2, 3, 4, None, 0, -1],
                         weights=[40, 25, 12, 8, 6, 5, 4])[0]
    cust = random.choices([random.randint(1000, 1799), None],
                          weights=[92, 8])[0]
    price = round(np.random.uniform(5, 250), 2)
    rows.append({
        "transaction_id": tid,
        "customer_id": "" if cust is None else cust,
        "txn_date": d.strftime(fmt),
        "category": random.choice(CATEGORIES),
        "channel": random.choice(CHANNELS),
        "quantity": "" if qty is None else qty,
        "unit_price": price,
    })
# inject ~150 exact duplicate transactions
for _ in range(150):
    rows.append(random.choice(rows).copy())
random.shuffle(rows)

with open(os.path.join(RAW, "transactions_raw.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=["transaction_id", "customer_id", "txn_date",
                                      "category", "channel", "quantity", "unit_price"])
    w.writeheader(); w.writerows(rows)

print(f"raw transactions: {len(rows):,} rows  (incl. duplicates & dirty values)")
print(f"raw customers:    {len(customers):,} rows  (incl. duplicates)")
