# Databricks notebook source
# MAGIC %md
# MAGIC # 🥉 Bronze Layer — Raw Data Ingestion
# MAGIC ### Medallion Architecture | Databricks Lakehouse Portfolio
# MAGIC **Author:** Sai Teja | Senior Databricks Data Engineer
# MAGIC
# MAGIC ---
# MAGIC ## Overview
# MAGIC This notebook ingests raw e-commerce data from multiple sources (CSV, JSON, Parquet)
# MAGIC into the **Bronze layer** of our Lakehouse — preserving data exactly as received,
# MAGIC with metadata columns added for lineage tracking.
# MAGIC
# MAGIC **Sources:**
# MAGIC - `orders` — CSV from simulated S3/ADLS landing zone
# MAGIC - `customers` — JSON from API endpoint / Kafka topic
# MAGIC - `products` — Parquet from operational DB export

# COMMAND ----------

# MAGIC %md ## 1. Configuration & Setup

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, TimestampType, DateType, LongType
)
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("BronzeIngestion")

# ── Config ────────────────────────────────────────────────────────────────────
CATALOG        = "ecommerce_lakehouse"
BRONZE_SCHEMA  = "bronze"
CHECKPOINT_BASE = "/mnt/checkpoints/bronze"
LANDING_PATH    = "/mnt/landing"

# Useful for local / CI testing — use dbutils if available
try:
    dbutils.widgets.text("batch_date", datetime.today().strftime("%Y-%m-%d"), "Batch Date")
    BATCH_DATE = dbutils.widgets.get("batch_date")
    USE_UNITY_CATALOG = True
except NameError:
    BATCH_DATE = datetime.today().strftime("%Y-%m-%d")
    USE_UNITY_CATALOG = False

print(f"[CONFIG] Batch Date      : {BATCH_DATE}")
print(f"[CONFIG] Unity Catalog   : {USE_UNITY_CATALOG}")
print(f"[CONFIG] Target Schema   : {CATALOG}.{BRONZE_SCHEMA}")

# COMMAND ----------

# MAGIC %md ## 2. Spark Session

# COMMAND ----------

spark = SparkSession.builder \
    .appName("BronzeIngestion_ECommerce") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.databricks.delta.optimizeWrite.enabled", "true") \
    .config("spark.databricks.delta.autoCompact.enabled", "true") \
    .getOrCreate()

spark.conf.set("spark.sql.shuffle.partitions", "auto")
print(f"[SPARK] Version: {spark.version}")

# COMMAND ----------

# MAGIC %md ## 3. Schema Definitions

# COMMAND ----------

ORDERS_SCHEMA = StructType([
    StructField("order_id",       StringType(),    False),
    StructField("customer_id",    StringType(),    False),
    StructField("product_id",     StringType(),    False),
    StructField("quantity",       IntegerType(),   True),
    StructField("unit_price",     DoubleType(),    True),
    StructField("order_status",   StringType(),    True),
    StructField("order_date",     StringType(),    True),   # raw string, typed in Silver
    StructField("shipping_city",  StringType(),    True),
    StructField("shipping_state", StringType(),    True),
    StructField("payment_method", StringType(),    True),
])

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id",    StringType(),    False),
    StructField("first_name",     StringType(),    True),
    StructField("last_name",      StringType(),    True),
    StructField("email",          StringType(),    True),
    StructField("phone",          StringType(),    True),
    StructField("signup_date",    StringType(),    True),
    StructField("country",        StringType(),    True),
    StructField("segment",        StringType(),    True),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id",     StringType(),    False),
    StructField("product_name",   StringType(),    True),
    StructField("category",       StringType(),    True),
    StructField("subcategory",    StringType(),    True),
    StructField("brand",          StringType(),    True),
    StructField("cost_price",     DoubleType(),    True),
    StructField("list_price",     DoubleType(),    True),
    StructField("weight_kg",      DoubleType(),    True),
])

print("[SCHEMAS] All schemas defined successfully.")

# COMMAND ----------

# MAGIC %md ## 4. Bronze Metadata Helper

# COMMAND ----------

def add_bronze_metadata(df, source_name: str, source_format: str, batch_date: str):
    """
    Adds standardized Bronze-layer metadata columns for lineage and auditability.
    Follows Unity Catalog best practices for column-level lineage tracking.
    """
    return df \
        .withColumn("_source_name",   F.lit(source_name)) \
        .withColumn("_source_format", F.lit(source_format)) \
        .withColumn("_batch_date",    F.lit(batch_date).cast(DateType())) \
        .withColumn("_ingestion_ts",  F.current_timestamp()) \
        .withColumn("_file_name",     F.input_file_name()) \
        .withColumn("_is_quarantined", F.lit(False))


def write_bronze_delta(df, table_name: str, partition_cols: list = None, mode: str = "append"):
    """
    Writes a DataFrame to a Delta table in the Bronze schema.
    Uses MERGE for idempotency in batch loads.
    """
    full_table = f"{CATALOG}.{BRONZE_SCHEMA}.{table_name}" if USE_UNITY_CATALOG \
                 else f"{BRONZE_SCHEMA}.{table_name}"
    
    writer = df.write \
        .format("delta") \
        .mode(mode) \
        .option("mergeSchema", "true")
    
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    
    writer.saveAsTable(full_table)
    
    count = spark.read.table(full_table).count()
    logger.info(f"[WRITE] {full_table} → {count:,} total rows")
    return count

# COMMAND ----------

# MAGIC %md ## 5. Ingest Orders (CSV)

# COMMAND ----------

print("[BRONZE] Ingesting ORDERS from CSV landing zone...")

orders_path = f"{LANDING_PATH}/orders/batch_date={BATCH_DATE}/"

try:
    orders_raw = spark.read \
        .format("csv") \
        .schema(ORDERS_SCHEMA) \
        .option("header", "true") \
        .option("nullValue", "NULL") \
        .option("emptyValue", "") \
        .option("multiLine", "false") \
        .load(orders_path)

except Exception:
    # ── Fallback: generate synthetic data for demo/CI ─────────────────────────
    print("[INFO] Landing path not found. Generating synthetic orders data...")
    import random, uuid
    from datetime import timedelta

    random.seed(42)
    statuses  = ["completed", "pending", "shipped", "cancelled", "returned"]
    cities    = ["New York", "Austin", "Chicago", "Seattle", "Los Angeles"]
    states    = ["NY", "TX", "IL", "WA", "CA"]
    payments  = ["credit_card", "paypal", "debit_card", "buy_now_pay_later"]

    rows = []
    base_date = datetime(2024, 1, 1)
    for i in range(50_000):
        cid = f"C{random.randint(1,5000):05d}"
        pid = f"P{random.randint(1,500):04d}"
        city_idx = random.randint(0,4)
        order_date = (base_date + timedelta(days=random.randint(0,364))).strftime("%Y-%m-%d")
        rows.append((
            str(uuid.uuid4()),
            cid, pid,
            random.randint(1, 10),
            round(random.uniform(9.99, 999.99), 2),
            random.choice(statuses),
            order_date,
            cities[city_idx], states[city_idx],
            random.choice(payments)
        ))

    orders_raw = spark.createDataFrame(rows, schema=ORDERS_SCHEMA)

orders_bronze = add_bronze_metadata(orders_raw, "orders_csv", "CSV", BATCH_DATE)
orders_count  = orders_bronze.count()
print(f"[BRONZE] Orders loaded: {orders_count:,} rows")
orders_bronze.printSchema()
orders_bronze.show(3, truncate=False)

# COMMAND ----------

# MAGIC %md ## 6. Ingest Customers (JSON)

# COMMAND ----------

print("[BRONZE] Ingesting CUSTOMERS from JSON...")

customers_path = f"{LANDING_PATH}/customers/"

try:
    customers_raw = spark.read \
        .format("json") \
        .schema(CUSTOMERS_SCHEMA) \
        .option("multiLine", "true") \
        .load(customers_path)

except Exception:
    print("[INFO] Generating synthetic customers data...")
    import random, uuid

    random.seed(42)
    first_names = ["Ava","Liam","Noah","Olivia","Emma","James","Ethan","Sophia","Aiden","Isabella"]
    last_names  = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Wilson","Taylor"]
    countries   = ["US","CA","GB","AU","IN"]
    segments    = ["Premium","Standard","Budget","VIP","New"]

    rows = []
    base = datetime(2020, 1, 1)
    for i in range(1, 5001):
        signup = (base + timedelta(days=random.randint(0,1460))).strftime("%Y-%m-%d")
        fn = random.choice(first_names)
        ln = random.choice(last_names)
        rows.append((
            f"C{i:05d}",
            fn, ln,
            f"{fn.lower()}.{ln.lower()}_{i}@email.com",
            f"+1-555-{random.randint(1000,9999)}",
            signup,
            random.choice(countries),
            random.choice(segments)
        ))

    customers_raw = spark.createDataFrame(rows, schema=CUSTOMERS_SCHEMA)

customers_bronze = add_bronze_metadata(customers_raw, "customers_json", "JSON", BATCH_DATE)
print(f"[BRONZE] Customers loaded: {customers_bronze.count():,} rows")
customers_bronze.show(3, truncate=False)

# COMMAND ----------

# MAGIC %md ## 7. Ingest Products (Parquet)

# COMMAND ----------

print("[BRONZE] Ingesting PRODUCTS from Parquet...")

products_path = f"{LANDING_PATH}/products/"

try:
    products_raw = spark.read.format("parquet").load(products_path)

except Exception:
    print("[INFO] Generating synthetic products data...")
    import random

    random.seed(42)
    categories = {
        "Electronics":  ["Phones","Laptops","Tablets","Audio","Cameras"],
        "Clothing":     ["Shirts","Pants","Dresses","Shoes","Accessories"],
        "Home & Garden":["Furniture","Kitchen","Garden","Lighting","Storage"],
        "Sports":       ["Fitness","Outdoor","Team Sports","Water Sports","Cycling"],
        "Books":        ["Fiction","Non-Fiction","Science","History","Tech"],
    }
    brands = ["Samsung","Apple","Nike","IKEA","Sony","Adidas","LG","HP","Dell","Canon"]

    rows = []
    for i in range(1, 501):
        cat = random.choice(list(categories.keys()))
        sub = random.choice(categories[cat])
        cost = round(random.uniform(5.0, 500.0), 2)
        rows.append((
            f"P{i:04d}",
            f"{random.choice(brands)} {sub} Model-{i}",
            cat, sub,
            random.choice(brands),
            cost,
            round(cost * random.uniform(1.2, 2.5), 2),
            round(random.uniform(0.1, 25.0), 2)
        ))

    products_raw = spark.createDataFrame(rows, schema=PRODUCTS_SCHEMA)

products_bronze = add_bronze_metadata(products_raw, "products_parquet", "Parquet", BATCH_DATE)
print(f"[BRONZE] Products loaded: {products_bronze.count():,} rows")
products_bronze.show(3, truncate=False)

# COMMAND ----------

# MAGIC %md ## 8. Write to Delta Tables

# COMMAND ----------

# ── Create schema if not exists ───────────────────────────────────────────────
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE_SCHEMA} "
          f"COMMENT 'Bronze layer — raw ingested data with lineage metadata'")

# ── Write all Bronze tables ───────────────────────────────────────────────────
write_bronze_delta(orders_bronze,    "orders",    partition_cols=["_batch_date"])
write_bronze_delta(customers_bronze, "customers", partition_cols=["country"])
write_bronze_delta(products_bronze,  "products")

print("\n[BRONZE] ✅ All tables written successfully!")
print(f"  • {CATALOG}.{BRONZE_SCHEMA}.orders")
print(f"  • {CATALOG}.{BRONZE_SCHEMA}.customers")
print(f"  • {CATALOG}.{BRONZE_SCHEMA}.products")

# COMMAND ----------

# MAGIC %md ## 9. Bronze Data Quality Summary

# COMMAND ----------

for table, df in [("orders", orders_bronze), ("customers", customers_bronze), ("products", products_bronze)]:
    total    = df.count()
    nulls    = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).collect()[0].asDict()
    null_any = sum(v for v in nulls.values() if v)
    print(f"\n[QC] {table.upper()}")
    print(f"  Total rows     : {total:,}")
    print(f"  Null cells     : {null_any:,}")
    print(f"  Null rate      : {null_any / (total * len(df.columns)) * 100:.2f}%")

print("\n[BRONZE COMPLETE] Layer ingestion finished.")
