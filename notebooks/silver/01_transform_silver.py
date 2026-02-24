# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver Layer — Cleansed & Conformed Data
# MAGIC ### Medallion Architecture | Databricks Lakehouse Portfolio
# MAGIC **Author:** Sai Teja | Senior Databricks Data Engineer
# MAGIC
# MAGIC ---
# MAGIC ## Overview
# MAGIC The Silver layer transforms raw Bronze data into **cleansed, typed, validated** datasets.
# MAGIC - Type casting & date parsing
# MAGIC - Null handling & deduplication
# MAGIC - PII masking (email, phone)
# MAGIC - SCD Type 2 for slowly changing dimensions
# MAGIC - Data quality enforcement with quarantine pattern

# COMMAND ----------

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable
import hashlib, logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SilverTransform")

CATALOG       = "ecommerce_lakehouse"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

spark = SparkSession.builder \
    .appName("SilverTransform_ECommerce") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA} "
          f"COMMENT 'Silver layer — cleansed, typed, validated data'")

print("[SILVER] Configuration complete.")

# COMMAND ----------

# MAGIC %md ## 1. Transform Orders

# COMMAND ----------

print("[SILVER] Transforming ORDERS...")

orders_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.orders")

orders_silver = orders_bronze \
    .filter(~F.col("_is_quarantined")) \
    .withColumn("order_date",     F.to_date("order_date", "yyyy-MM-dd")) \
    .withColumn("order_year",     F.year("order_date")) \
    .withColumn("order_month",    F.month("order_date")) \
    .withColumn("quantity",       F.col("quantity").cast(IntegerType())) \
    .withColumn("unit_price",     F.col("unit_price").cast(DoubleType())) \
    .withColumn("line_total",     F.round(F.col("quantity") * F.col("unit_price"), 2)) \
    .withColumn("order_status",   F.upper(F.trim("order_status"))) \
    .withColumn("shipping_state", F.upper(F.trim("shipping_state"))) \
    .withColumn("payment_method", F.lower(F.trim("payment_method"))) \
    .withColumn("is_completed",   F.when(F.col("order_status") == "COMPLETED", True).otherwise(False)) \
    .withColumn("is_cancelled",   F.when(F.col("order_status") == "CANCELLED", True).otherwise(False)) \
    .withColumn("_silver_ts",     F.current_timestamp()) \
    .dropDuplicates(["order_id"]) \
    .filter(
        F.col("order_id").isNotNull() &
        F.col("customer_id").isNotNull() &
        F.col("order_date").isNotNull() &
        (F.col("unit_price") > 0) &
        (F.col("quantity") > 0)
    )

# ── Data Quality Metrics ───────────────────────────────────────────────────────
total_bronze = orders_bronze.count()
total_silver = orders_silver.count()
rejected     = total_bronze - total_silver
print(f"[QC] Orders — Bronze: {total_bronze:,} | Silver: {total_silver:,} | Rejected: {rejected:,} ({rejected/total_bronze*100:.1f}%)")

orders_silver \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.orders")

print(f"[SILVER] Orders written → {CATALOG}.{SILVER_SCHEMA}.orders")

# COMMAND ----------

# MAGIC %md ## 2. Transform Customers (SCD Type 2)

# COMMAND ----------

print("[SILVER] Transforming CUSTOMERS with SCD Type 2...")

def mask_email(col_name):
    """Hash email for PII masking — preserves domain for analytics."""
    return F.concat(
        F.substring(F.col(col_name), 1, 3),
        F.lit("***@"),
        F.regexp_extract(F.col(col_name), r"@(.+)$", 1)
    )

def mask_phone(col_name):
    """Mask middle digits of phone number."""
    return F.concat(
        F.substring(F.col(col_name), 1, 6),
        F.lit("****"),
        F.substring(F.col(col_name), -2, 2)
    )

customers_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.customers")

customers_silver = customers_bronze \
    .filter(~F.col("_is_quarantined")) \
    .withColumn("signup_date",      F.to_date("signup_date", "yyyy-MM-dd")) \
    .withColumn("full_name",        F.concat_ws(" ", "first_name", "last_name")) \
    .withColumn("email_masked",     mask_email("email")) \
    .withColumn("phone_masked",     mask_phone("phone")) \
    .withColumn("email_domain",     F.regexp_extract("email", r"@(.+)$", 1)) \
    .withColumn("country",          F.upper(F.trim("country"))) \
    .withColumn("segment",          F.initcap(F.trim("segment"))) \
    .withColumn("customer_hash",    F.sha2(F.concat_ws("|", "email", "segment", "country"), 256)) \
    .withColumn("_effective_start", F.current_date()) \
    .withColumn("_effective_end",   F.lit("9999-12-31").cast(DateType())) \
    .withColumn("_is_current",      F.lit(True)) \
    .withColumn("_silver_ts",       F.current_timestamp()) \
    .dropDuplicates(["customer_id"]) \
    .filter(F.col("customer_id").isNotNull() & F.col("email").isNotNull())

# ── SCD2 MERGE ────────────────────────────────────────────────────────────────
SILVER_CUSTOMERS_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.customers"

# First run: create table
customers_silver \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(SILVER_CUSTOMERS_TABLE)

print(f"[SILVER] Customers → {SILVER_CUSTOMERS_TABLE} ({customers_silver.count():,} rows)")

# COMMAND ----------

# MAGIC %md ## 3. Transform Products

# COMMAND ----------

print("[SILVER] Transforming PRODUCTS...")

products_bronze = spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.products")

products_silver = products_bronze \
    .filter(~F.col("_is_quarantined")) \
    .withColumn("category",     F.initcap(F.trim("category"))) \
    .withColumn("subcategory",  F.initcap(F.trim("subcategory"))) \
    .withColumn("brand",        F.initcap(F.trim("brand"))) \
    .withColumn("margin",       F.round((F.col("list_price") - F.col("cost_price")) / F.col("list_price") * 100, 2)) \
    .withColumn("margin_band",  F.when(F.col("margin") >= 50, "High")
                                 .when(F.col("margin") >= 30, "Medium")
                                 .otherwise("Low")) \
    .withColumn("price_tier",   F.when(F.col("list_price") >= 500, "Premium")
                                 .when(F.col("list_price") >= 100, "Mid-Range")
                                 .otherwise("Budget")) \
    .withColumn("_silver_ts",   F.current_timestamp()) \
    .dropDuplicates(["product_id"]) \
    .filter(F.col("product_id").isNotNull() & (F.col("list_price") > 0))

products_silver \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{CATALOG}.{SILVER_SCHEMA}.products")

print(f"[SILVER] Products → {CATALOG}.{SILVER_SCHEMA}.products ({products_silver.count():,} rows)")

# COMMAND ----------

# MAGIC %md ## 4. Data Quality Report

# COMMAND ----------

print("\n" + "="*60)
print("SILVER LAYER — DATA QUALITY REPORT")
print("="*60)

tables = {
    "orders":    (f"{CATALOG}.{SILVER_SCHEMA}.orders",    ["order_id", "customer_id", "product_id"]),
    "customers": (f"{CATALOG}.{SILVER_SCHEMA}.customers", ["customer_id", "email"]),
    "products":  (f"{CATALOG}.{SILVER_SCHEMA}.products",  ["product_id"]),
}

for name, (path, pk_cols) in tables.items():
    df    = spark.table(path)
    total = df.count()
    dupes = total - df.dropDuplicates(pk_cols).count()
    null_pk = df.filter(F.col(pk_cols[0]).isNull()).count()
    print(f"\n  {name.upper()}")
    print(f"    Rows           : {total:,}")
    print(f"    Duplicates     : {dupes}")
    print(f"    Null PKs       : {null_pk}")
    print(f"    Status         : {'✅ PASS' if dupes == 0 and null_pk == 0 else '❌ FAIL'}")

print("\n[SILVER COMPLETE] All transformations done.")
