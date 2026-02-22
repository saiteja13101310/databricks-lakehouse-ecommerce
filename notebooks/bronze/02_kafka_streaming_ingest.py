# Databricks notebook source
# MAGIC %md
# MAGIC # 📡 Bronze — Kafka Structured Streaming Ingest
# MAGIC ### Real-Time Ingestion | Databricks Lakehouse Portfolio
# MAGIC **Author:** Sai Teja | Senior Databricks Data Engineer
# MAGIC
# MAGIC Ingests real-time order events from Kafka topics into Bronze Delta tables
# MAGIC using Structured Streaming with exactly-once semantics.

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

KAFKA_BOOTSTRAP = spark.conf.get("kafka.bootstrap.servers", "kafka-broker:9092")
KAFKA_TOPIC     = spark.conf.get("kafka.topic",             "ecommerce.orders")
CHECKPOINT_PATH = spark.conf.get("checkpoint.path",         "/mnt/checkpoints/kafka/orders")
CATALOG         = "ecommerce_lakehouse"
BRONZE_TABLE    = f"{CATALOG}.bronze.orders_stream"

# ── Order Event Schema (JSON payload from Kafka) ─────────────────────────────
ORDER_SCHEMA = StructType([
    StructField("order_id",       StringType(),  False),
    StructField("customer_id",    StringType(),  False),
    StructField("product_id",     StringType(),  False),
    StructField("quantity",       IntegerType(), True),
    StructField("unit_price",     DoubleType(),  True),
    StructField("order_status",   StringType(),  True),
    StructField("order_date",     StringType(),  True),
    StructField("shipping_city",  StringType(),  True),
    StructField("shipping_state", StringType(),  True),
    StructField("payment_method", StringType(),  True),
    StructField("event_ts",       LongType(),    True),   # epoch ms
])

# COMMAND ----------

# MAGIC %md ## Read from Kafka

# COMMAND ----------

kafka_stream = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
)

# COMMAND ----------

# MAGIC %md ## Parse JSON Payload

# COMMAND ----------

parsed_stream = (
    kafka_stream
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("data"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .select(
            "kafka_key", "topic", "partition", "offset", "kafka_ts",
            "data.*"
        )
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_name",  F.lit("kafka_orders"))
        .withColumn("event_ts",      (F.col("event_ts") / 1000).cast(TimestampType()))
        .withColumn("_is_quarantined", F.col("order_id").isNull())
)

# COMMAND ----------

# MAGIC %md ## Write to Bronze Delta (append)

# COMMAND ----------

query = (
    parsed_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .option("mergeSchema", "true")
        .partitionBy("_is_quarantined")
        .toTable(BRONZE_TABLE)
)

print(f"[KAFKA STREAM] Writing to {BRONZE_TABLE}")
print(f"[KAFKA STREAM] Checkpoint: {CHECKPOINT_PATH}")
