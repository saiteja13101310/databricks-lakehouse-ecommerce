"""
data_generator.py
-----------------
Generates realistic synthetic e-commerce data for local testing and CI/CD.
Run this script to populate the /data/sample/ directory with CSV/JSON/Parquet files.

Author: Sai Teja | Senior Databricks Data Engineer
"""

import os, random, uuid, json
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import numpy as np

random.seed(42)
np.random.seed(42)

OUTPUT_DIR = Path(__file__).parent.parent / "data" / "sample"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ── Helpers ───────────────────────────────────────────────────────────────────

def random_date(start: datetime, days: int) -> str:
    return (start + timedelta(days=random.randint(0, days))).strftime("%Y-%m-%d")


# ── 1. Generate Customers ─────────────────────────────────────────────────────

print("[DATA GEN] Generating customers...")

first_names = ["Ava","Liam","Noah","Olivia","Emma","James","Ethan","Sophia","Aiden","Isabella",
               "Mason","Charlotte","Lucas","Amelia","Logan","Harper","Elijah","Evelyn","Oliver","Abigail"]
last_names  = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Wilson","Taylor",
               "Anderson","Thomas","Jackson","White","Harris","Martin","Thompson","Martinez","Robinson","Clark"]
segments    = ["Premium","Standard","Budget","VIP","New"]
countries   = ["US","US","US","US","CA","GB","AU","IN","DE","FR"]   # US-weighted

customers = []
base_date = datetime(2020, 1, 1)
for i in range(1, 5_001):
    fn, ln = random.choice(first_names), random.choice(last_names)
    customers.append({
        "customer_id":  f"C{i:05d}",
        "first_name":   fn,
        "last_name":    ln,
        "email":        f"{fn.lower()}.{ln.lower()}_{i}@{'gmail' if random.random()>0.3 else 'outlook'}.com",
        "phone":        f"+1-555-{random.randint(1000,9999)}",
        "signup_date":  random_date(base_date, 1460),
        "country":      random.choice(countries),
        "segment":      random.choice(segments),
    })

customers_df = pd.DataFrame(customers)
customers_df.to_json(OUTPUT_DIR / "customers.json", orient="records", indent=2)
print(f"  → {len(customers_df):,} customers saved to data/sample/customers.json")


# ── 2. Generate Products ──────────────────────────────────────────────────────

print("[DATA GEN] Generating products...")

catalog = {
    "Electronics":  ["Wireless Earbuds","Smart Watch","Laptop","Tablet","USB Hub","Keyboard","Mouse","Monitor"],
    "Clothing":     ["Running Shoes","Denim Jacket","Yoga Pants","T-Shirt","Hoodie","Sneakers","Cap","Socks"],
    "Home & Garden":["Air Purifier","Coffee Maker","Desk Lamp","Planter","Bookshelf","Throw Pillow","Rug","Candle"],
    "Sports":       ["Yoga Mat","Dumbbell Set","Resistance Bands","Cycling Helmet","Tennis Racket","Jump Rope"],
    "Books":        ["Data Engineering Book","Python Guide","Machine Learning Text","Leadership Manual"],
}
brands = ["TechPro","FashionX","HomeStyle","SportElite","ReadWell","NovaTech","UrbanEdge","EcoLife"]

products = []
pid = 1
for cat, items in catalog.items():
    for item in items:
        for variant in range(3):
            cost = round(random.uniform(8, 400), 2)
            products.append({
                "product_id":   f"P{pid:04d}",
                "product_name": f"{random.choice(brands)} {item} v{variant+1}",
                "category":     cat,
                "subcategory":  item,
                "brand":        random.choice(brands),
                "cost_price":   cost,
                "list_price":   round(cost * random.uniform(1.3, 2.8), 2),
                "weight_kg":    round(random.uniform(0.1, 20.0), 2),
            })
            pid += 1

products_df = pd.DataFrame(products)
products_df.to_parquet(OUTPUT_DIR / "products.parquet", index=False)
print(f"  → {len(products_df):,} products saved to data/sample/products.parquet")


# ── 3. Generate Orders ────────────────────────────────────────────────────────

print("[DATA GEN] Generating orders (50,000 rows)...")

statuses      = ["completed","completed","completed","pending","shipped","cancelled","returned"]
payment_meths = ["credit_card","credit_card","paypal","debit_card","buy_now_pay_later"]
us_cities     = [("New York","NY"),("Austin","TX"),("Chicago","IL"),("Seattle","WA"),("Miami","FL"),
                 ("Denver","CO"),("Boston","MA"),("Atlanta","GA"),("Phoenix","AZ"),("Dallas","TX")]

orders = []
base_date = datetime(2024, 1, 1)
for _ in range(50_000):
    cid      = f"C{random.randint(1,5000):05d}"
    prod     = random.choice(products)
    city, st = random.choice(us_cities)
    qty      = random.randint(1, 6)
    orders.append({
        "order_id":       str(uuid.uuid4()),
        "customer_id":    cid,
        "product_id":     prod["product_id"],
        "quantity":       qty,
        "unit_price":     prod["list_price"],
        "order_status":   random.choice(statuses),
        "order_date":     random_date(base_date, 364),
        "shipping_city":  city,
        "shipping_state": st,
        "payment_method": random.choice(payment_meths),
    })

orders_df = pd.DataFrame(orders)
orders_df.to_csv(OUTPUT_DIR / "orders.csv", index=False)
print(f"  → {len(orders_df):,} orders saved to data/sample/orders.csv")

# ── Summary ───────────────────────────────────────────────────────────────────
print("\n[COMPLETE] Sample data generation done!")
print(f"  Customers : {len(customers_df):,}")
print(f"  Products  : {len(products_df):,}")
print(f"  Orders    : {len(orders_df):,}")
print(f"  Output    : {OUTPUT_DIR}")
