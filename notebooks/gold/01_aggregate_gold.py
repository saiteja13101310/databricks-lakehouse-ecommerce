# Databricks notebook source
# MAGIC %md
# MAGIC # 🥇 Gold Layer — Business-Ready Aggregations
# MAGIC ### Medallion Architecture | Databricks Lakehouse Portfolio
# MAGIC **Author:** Sai Teja | Senior Databricks Data Engineer
# MAGIC
# MAGIC ---
# MAGIC ## Overview
# MAGIC Gold layer produces **business-ready, analytics-optimized** fact and dimension tables
# MAGIC consumed by Power BI, Tableau, Databricks SQL dashboards, and ML features.
# MAGIC
# MAGIC **Outputs:**
# MAGIC - `fact_sales`              — Core sales fact table
# MAGIC - `dim_customers`           — Customer dimension
# MAGIC - `dim_products`            — Product dimension
# MAGIC - `agg_daily_revenue`       — Daily revenue metrics
# MAGIC - `agg_customer_ltv`        — Customer lifetime value
# MAGIC - `agg_product_performance` — Product performance metrics

# COMMAND ----------

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import *
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("GoldAggregation")

CATALOG       = "ecommerce_lakehouse"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA   = "gold"

spark = SparkSession.builder \
    .appName("GoldAggregation_ECommerce") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{GOLD_SCHEMA} "
          f"COMMENT 'Gold layer — business-ready aggregated tables for BI and analytics'")

print("[GOLD] Configuration complete.")

# COMMAND ----------

# MAGIC %md ## 1. Load Silver Tables

# COMMAND ----------

orders    = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.orders")
customers = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.customers")
products  = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.products")

print(f"[LOAD] Orders    : {orders.count():,}")
print(f"[LOAD] Customers : {customers.count():,}")
print(f"[LOAD] Products  : {products.count():,}")

# COMMAND ----------

# MAGIC %md ## 2. Fact Sales Table

# COMMAND ----------

print("[GOLD] Building FACT_SALES...")

fact_sales = orders \
    .join(customers.select("customer_id", "full_name", "country", "segment", "email_domain"),
          on="customer_id", how="left") \
    .join(products.select("product_id", "product_name", "category", "subcategory", "brand", "margin", "price_tier"),
          on="product_id", how="left") \
    .select(
        "order_id", "order_date", "order_year", "order_month",
        "customer_id", "full_name", "country", "segment",
        "product_id", "product_name", "category", "subcategory", "brand",
        "quantity", "unit_price", "line_total",
        "order_status", "is_completed", "is_cancelled",
        "shipping_city", "shipping_state", "payment_method",
        "margin", "price_tier",
        F.current_timestamp().alias("_gold_ts")
    )

fact_sales \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.fact_sales")

# ── Z-ORDER for fast BI queries ───────────────────────────────────────────────
spark.sql(f"OPTIMIZE {CATALOG}.{GOLD_SCHEMA}.fact_sales ZORDER BY (customer_id, category, order_date)")

print(f"[GOLD] fact_sales written: {fact_sales.count():,} rows")

# COMMAND ----------

# MAGIC %md ## 3. Daily Revenue Aggregation

# COMMAND ----------

print("[GOLD] Building AGG_DAILY_REVENUE...")

agg_daily_revenue = fact_sales \
    .filter(F.col("is_completed")) \
    .groupBy("order_date", "order_year", "order_month", "category", "country") \
    .agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.sum("line_total").alias("gross_revenue"),
        F.sum(F.when(F.col("is_cancelled"), F.col("line_total")).otherwise(0)).alias("cancelled_revenue"),
        F.avg("line_total").alias("avg_order_value"),
        F.sum("quantity").alias("total_units_sold"),
        F.avg("margin").alias("avg_margin_pct"),
    ) \
    .withColumn("net_revenue", F.col("gross_revenue") - F.col("cancelled_revenue")) \
    .withColumn("revenue_per_customer", F.round(F.col("gross_revenue") / F.col("unique_customers"), 2)) \
    .withColumn("_gold_ts", F.current_timestamp()) \
    .orderBy("order_date")

agg_daily_revenue \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year") \
    .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.agg_daily_revenue")

print(f"[GOLD] agg_daily_revenue written: {agg_daily_revenue.count():,} rows")

# COMMAND ----------

# MAGIC %md ## 4. Customer Lifetime Value (LTV)

# COMMAND ----------

print("[GOLD] Building AGG_CUSTOMER_LTV...")

w_customer = Window.partitionBy("customer_id").orderBy("order_date")
w_rank     = Window.orderBy(F.desc("lifetime_value"))

agg_customer_ltv = fact_sales \
    .filter(F.col("is_completed")) \
    .groupBy("customer_id", "full_name", "country", "segment", "email_domain") \
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum("line_total").alias("lifetime_value"),
        F.avg("line_total").alias("avg_order_value"),
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.countDistinct("category").alias("categories_purchased"),
        F.countDistinct("payment_method").alias("payment_methods_used"),
        F.sum("quantity").alias("total_units"),
    ) \
    .withColumn("days_as_customer",
        F.datediff(F.col("last_order_date"), F.col("first_order_date")) + 1) \
    .withColumn("purchase_frequency",
        F.round(F.col("total_orders") / (F.col("days_as_customer") / 30.0), 2)) \
    .withColumn("ltv_rank",     F.rank().over(w_rank)) \
    .withColumn("ltv_tier",
        F.when(F.col("lifetime_value") >= 5000, "Platinum")
         .when(F.col("lifetime_value") >= 2000, "Gold")
         .when(F.col("lifetime_value") >= 500,  "Silver")
         .otherwise("Bronze")) \
    .withColumn("churn_risk",
        F.when(F.datediff(F.current_date(), F.col("last_order_date")) > 90, "High")
         .when(F.datediff(F.current_date(), F.col("last_order_date")) > 45, "Medium")
         .otherwise("Low")) \
    .withColumn("_gold_ts", F.current_timestamp())

agg_customer_ltv \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.agg_customer_ltv")

print(f"[GOLD] agg_customer_ltv written: {agg_customer_ltv.count():,} rows")
print("\nTop 5 Customers by LTV:")
agg_customer_ltv.orderBy(F.desc("lifetime_value")).select("customer_id","full_name","lifetime_value","ltv_tier","churn_risk").show(5)

# COMMAND ----------

# MAGIC %md ## 5. Product Performance

# COMMAND ----------

print("[GOLD] Building AGG_PRODUCT_PERFORMANCE...")

agg_product_perf = fact_sales \
    .groupBy("product_id", "product_name", "category", "subcategory", "brand", "price_tier") \
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum(F.when(F.col("is_completed"), 1).otherwise(0)).alias("completed_orders"),
        F.sum(F.when(F.col("is_cancelled"), 1).otherwise(0)).alias("cancelled_orders"),
        F.sum("quantity").alias("total_units_sold"),
        F.sum(F.when(F.col("is_completed"), F.col("line_total")).otherwise(0)).alias("total_revenue"),
        F.avg("unit_price").alias("avg_selling_price"),
        F.avg("margin").alias("avg_margin_pct"),
        F.countDistinct("customer_id").alias("unique_buyers"),
        F.countDistinct("country").alias("countries_sold_in"),
    ) \
    .withColumn("conversion_rate",
        F.round(F.col("completed_orders") / F.col("total_orders") * 100, 1)) \
    .withColumn("cancellation_rate",
        F.round(F.col("cancelled_orders") / F.col("total_orders") * 100, 1)) \
    .withColumn("revenue_rank",
        F.rank().over(Window.orderBy(F.desc("total_revenue")))) \
    .withColumn("performance_tier",
        F.when(F.col("revenue_rank") <= 50, "Star")
         .when(F.col("revenue_rank") <= 150, "Good")
         .otherwise("Laggard")) \
    .withColumn("_gold_ts", F.current_timestamp())

agg_product_perf \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.agg_product_performance")

print(f"[GOLD] agg_product_performance written: {agg_product_perf.count():,} rows")

# COMMAND ----------

# MAGIC %md ## 6. Executive KPI Summary

# COMMAND ----------

print("\n" + "="*60)
print("GOLD LAYER — EXECUTIVE KPI SUMMARY")
print("="*60)

fs   = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.fact_sales")
ltv  = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.agg_customer_ltv")
prod = spark.table(f"{CATALOG}.{GOLD_SCHEMA}.agg_product_performance")

total_rev    = fs.filter("is_completed").agg(F.sum("line_total")).collect()[0][0]
total_orders = fs.count()
comp_rate    = fs.filter("is_completed").count() / total_orders * 100
top_cat      = fs.filter("is_completed").groupBy("category").agg(F.sum("line_total").alias("rev")).orderBy(F.desc("rev")).first()["category"]
plat_custs   = ltv.filter(F.col("ltv_tier") == "Platinum").count()

print(f"\n  Total Revenue         : ${total_rev:,.2f}")
print(f"  Total Orders          : {total_orders:,}")
print(f"  Completion Rate       : {comp_rate:.1f}%")
print(f"  Top Category          : {top_cat}")
print(f"  Platinum Customers    : {plat_custs:,}")
print(f"  Star Products         : {prod.filter(F.col('performance_tier')=='Star').count()}")

print("\n[GOLD COMPLETE] All Gold tables ready for BI consumption.")
