# Databricks notebook source
# MAGIC %md
# MAGIC # ⚡ Delta Live Tables (DLT) Pipeline
# MAGIC ### Real-Time Streaming Lakehouse | Databricks Portfolio
# MAGIC **Author:** Sai Teja | Senior Databricks Data Engineer
# MAGIC
# MAGIC ---
# MAGIC ## Pipeline Architecture
# MAGIC ```
# MAGIC  [Kafka / Auto Loader]
# MAGIC         │
# MAGIC    ┌────▼─────┐     ┌───────────────┐     ┌──────────────────┐
# MAGIC    │  Bronze  │────▶│    Silver     │────▶│      Gold        │
# MAGIC    │  (Raw)   │     │  (Cleansed)   │     │  (Aggregated)    │
# MAGIC    └──────────┘     └───────────────┘     └──────────────────┘
# MAGIC         ▲
# MAGIC    Auto Loader /
# MAGIC    Structured Streaming
# MAGIC ```

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import *

# ─── Configuration ─────────────────────────────────────────────────────────────
LANDING_PATH   = spark.conf.get("landing_path",   "/mnt/landing/stream")
CHECKPOINT_PATH = spark.conf.get("checkpoint_path", "/mnt/checkpoints/dlt")

# ─── Bronze: Auto Loader Streaming Ingest ──────────────────────────────────────

@dlt.table(
    name="bronze_orders_stream",
    comment="Raw streaming orders ingested via Auto Loader from cloud storage.",
    table_properties={
        "quality":    "bronze",
        "pipelines.autoOptimize.zOrderCols": "order_id",
    }
)
def bronze_orders_stream():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/orders_schema")
            .option("cloudFiles.maxFilesPerTrigger", 1000)
            .load(f"{LANDING_PATH}/orders/")
            .withColumn("_ingestion_ts", F.current_timestamp())
            .withColumn("_source_file",  F.input_file_name())
    )


@dlt.table(
    name="bronze_events_stream",
    comment="Raw clickstream / user event data from Kafka via Auto Loader.",
    table_properties={"quality": "bronze"}
)
def bronze_events_stream():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/events_schema")
            .load(f"{LANDING_PATH}/events/")
            .withColumn("_ingestion_ts", F.current_timestamp())
            .withColumn("event_date",    F.to_date("event_timestamp"))
    )

# ─── Silver: Expectations + Cleansing ──────────────────────────────────────────

@dlt.expect_or_drop("valid_order_id",    "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("positive_amount",   "line_total > 0")
@dlt.expect("valid_status", "order_status IN ('completed','pending','shipped','cancelled','returned')")
@dlt.table(
    name="silver_orders",
    comment="Cleansed, typed, validated orders. Failed DQ rows auto-quarantined.",
    table_properties={
        "quality":   "silver",
        "delta.enableChangeDataFeed": "true",
    }
)
def silver_orders():
    return (
        dlt.read_stream("bronze_orders_stream")
            .withColumn("order_date",     F.to_date("order_date"))
            .withColumn("order_year",     F.year("order_date"))
            .withColumn("order_month",    F.month("order_date"))
            .withColumn("quantity",       F.col("quantity").cast(IntegerType()))
            .withColumn("unit_price",     F.col("unit_price").cast(DoubleType()))
            .withColumn("line_total",     F.round(F.col("quantity") * F.col("unit_price"), 2))
            .withColumn("order_status",   F.lower(F.trim("order_status")))
            .withColumn("shipping_state", F.upper(F.trim("shipping_state")))
            .withColumn("_silver_ts",     F.current_timestamp())
    )


@dlt.expect_or_drop("valid_event_type", "event_type IN ('page_view','add_to_cart','purchase','search','review')")
@dlt.expect_or_drop("valid_user_id",    "user_id IS NOT NULL")
@dlt.table(
    name="silver_events",
    comment="Validated clickstream events with session attribution.",
    table_properties={"quality": "silver"}
)
def silver_events():
    return (
        dlt.read_stream("bronze_events_stream")
            .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
            .withColumn("event_date",      F.to_date("event_timestamp"))
            .withColumn("event_hour",      F.hour("event_timestamp"))
            .withColumn("event_type",      F.lower(F.trim("event_type")))
            .withColumn("device_type",     F.lower(F.trim("device_type")))
            .withColumn("_silver_ts",      F.current_timestamp())
    )

# ─── Gold: Real-Time Business Metrics (Stateful Streaming) ────────────────────

@dlt.table(
    name="gold_hourly_revenue",
    comment="Real-time hourly revenue aggregated by category and region — refreshed every trigger.",
    table_properties={"quality": "gold"}
)
def gold_hourly_revenue():
    return (
        dlt.read_stream("silver_orders")
            .filter(F.col("order_status") == "completed")
            .withColumn("order_hour", F.date_trunc("hour", F.current_timestamp()))
            .groupBy(
                F.window("order_date", "1 hour").alias("window"),
                "order_year", "order_month", "shipping_state"
            )
            .agg(
                F.count("order_id").alias("orders"),
                F.sum("line_total").alias("revenue"),
                F.avg("line_total").alias("avg_order_value"),
                F.sum("quantity").alias("units_sold"),
            )
            .withColumn("window_start", F.col("window.start"))
            .withColumn("window_end",   F.col("window.end"))
            .drop("window")
            .withColumn("_gold_ts", F.current_timestamp())
    )


@dlt.table(
    name="gold_funnel_metrics",
    comment="Real-time conversion funnel: view → cart → purchase.",
    table_properties={"quality": "gold"}
)
def gold_funnel_metrics():
    events = dlt.read_stream("silver_events")
    return (
        events
            .groupBy("event_date", "device_type")
            .agg(
                F.sum(F.when(F.col("event_type") == "page_view",    1).otherwise(0)).alias("page_views"),
                F.sum(F.when(F.col("event_type") == "add_to_cart",  1).otherwise(0)).alias("add_to_carts"),
                F.sum(F.when(F.col("event_type") == "purchase",     1).otherwise(0)).alias("purchases"),
                F.countDistinct("user_id").alias("unique_users"),
            )
            .withColumn("cart_rate",
                F.round(F.col("add_to_carts") / F.col("page_views") * 100, 2))
            .withColumn("purchase_rate",
                F.round(F.col("purchases") / F.col("add_to_carts") * 100, 2))
            .withColumn("_gold_ts", F.current_timestamp())
    )
