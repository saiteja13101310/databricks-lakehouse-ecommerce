"""
Unit Tests — Bronze Layer Ingestion
Tests PySpark transformations without a live Databricks cluster.
"""

import pytest
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .master("local[2]") \
        .appName("BronzeTests") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()


def add_bronze_metadata(df, source_name, source_format, batch_date):
    """Replicate the bronze metadata function for testing."""
    from pyspark.sql.types import DateType
    return df \
        .withColumn("_source_name",    F.lit(source_name)) \
        .withColumn("_source_format",  F.lit(source_format)) \
        .withColumn("_batch_date",     F.lit(batch_date).cast(DateType())) \
        .withColumn("_ingestion_ts",   F.current_timestamp()) \
        .withColumn("_is_quarantined", F.lit(False))


class TestBronzeMetadata:
    def test_metadata_columns_added(self, spark):
        raw = spark.createDataFrame([(1, "test")], ["id", "value"])
        result = add_bronze_metadata(raw, "test_source", "CSV", "2024-01-01")
        cols = result.columns
        assert "_source_name"    in cols
        assert "_source_format"  in cols
        assert "_batch_date"     in cols
        assert "_ingestion_ts"   in cols
        assert "_is_quarantined" in cols

    def test_source_name_value(self, spark):
        raw = spark.createDataFrame([(1,)], ["id"])
        result = add_bronze_metadata(raw, "orders_csv", "CSV", "2024-01-01")
        row = result.collect()[0]
        assert row["_source_name"] == "orders_csv"

    def test_quarantine_flag_false(self, spark):
        raw = spark.createDataFrame([(1,)], ["id"])
        result = add_bronze_metadata(raw, "test", "CSV", "2024-01-01")
        row = result.collect()[0]
        assert row["_is_quarantined"] == False

    def test_original_columns_preserved(self, spark):
        raw = spark.createDataFrame([(1, "abc", 9.99)], ["id", "name", "price"])
        result = add_bronze_metadata(raw, "test", "Parquet", "2024-01-01")
        assert "id" in result.columns
        assert "name" in result.columns
        assert "price" in result.columns


class TestSilverTransformations:
    def test_line_total_calculation(self, spark):
        data = [(1, 3, 29.99), (2, 5, 10.00)]
        df = spark.createDataFrame(data, ["id", "quantity", "unit_price"])
        result = df.withColumn("line_total", F.round(F.col("quantity") * F.col("unit_price"), 2))
        rows = {r["id"]: r["line_total"] for r in result.collect()}
        assert rows[1] == 89.97
        assert rows[2] == 50.00

    def test_null_filter_removes_invalid_rows(self, spark):
        data = [("ORD-1", "CUST-1"), ("ORD-2", None), (None, "CUST-3")]
        df = spark.createDataFrame(data, ["order_id", "customer_id"])
        result = df.filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
        assert result.count() == 1

    def test_deduplication(self, spark):
        data = [("ORD-1", "A"), ("ORD-1", "A"), ("ORD-2", "B")]
        df = spark.createDataFrame(data, ["order_id", "value"])
        result = df.dropDuplicates(["order_id"])
        assert result.count() == 2

    def test_order_status_normalized(self, spark):
        data = [(" completed ", None), ("CANCELLED", None)]
        df = spark.createDataFrame(data, ["order_status", "x"])
        result = df.withColumn("order_status", F.upper(F.trim("order_status")))
        statuses = [r["order_status"] for r in result.collect()]
        assert "COMPLETED" in statuses
        assert "CANCELLED" in statuses

    def test_margin_calculation(self, spark):
        data = [("P001", 100.0, 250.0), ("P002", 50.0, 100.0)]
        df = spark.createDataFrame(data, ["product_id", "cost_price", "list_price"])
        result = df.withColumn(
            "margin_pct",
            F.round((F.col("list_price") - F.col("cost_price")) / F.col("list_price") * 100, 2)
        )
        rows = {r["product_id"]: r["margin_pct"] for r in result.collect()}
        assert rows["P001"] == 60.0
        assert rows["P002"] == 50.0


class TestGoldAggregations:
    def test_revenue_aggregation(self, spark):
        data = [
            ("ORD-1", "2024-01-01", 100.0, True,  False),
            ("ORD-2", "2024-01-01", 200.0, True,  False),
            ("ORD-3", "2024-01-01",  50.0, False, True),
        ]
        df = spark.createDataFrame(data, ["order_id", "order_date", "line_total", "is_completed", "is_cancelled"])
        agg = df.groupBy("order_date").agg(
            F.count("order_id").alias("total_orders"),
            F.sum("line_total").alias("gross_revenue"),
            F.sum(F.when(F.col("is_completed"), F.col("line_total")).otherwise(0)).alias("net_revenue"),
        )
        row = agg.filter(F.col("order_date") == "2024-01-01").first()
        assert row["total_orders"]  == 3
        assert row["gross_revenue"] == 350.0
        assert row["net_revenue"]   == 300.0

    def test_ltv_tier_assignment(self, spark):
        data = [(6000.0,), (2500.0,), (800.0,), (100.0,)]
        df = spark.createDataFrame(data, ["lifetime_value"])
        result = df.withColumn("ltv_tier",
            F.when(F.col("lifetime_value") >= 5000, "Platinum")
             .when(F.col("lifetime_value") >= 2000, "Gold")
             .when(F.col("lifetime_value") >= 500,  "Silver")
             .otherwise("Bronze")
        )
        tiers = [r["ltv_tier"] for r in result.collect()]
        assert tiers == ["Platinum", "Gold", "Silver", "Bronze"]

    def test_churn_risk_labels(self, spark):
        from datetime import datetime, timedelta
        today = date.today()
        data = [
            ("C001", (today - timedelta(days=100)).strftime("%Y-%m-%d")),
            ("C002", (today - timedelta(days=60)).strftime("%Y-%m-%d")),
            ("C003", (today - timedelta(days=10)).strftime("%Y-%m-%d")),
        ]
        df = spark.createDataFrame(data, ["customer_id", "last_order"])
        result = df.withColumn("last_order_date", F.to_date("last_order")) \
                   .withColumn("churn_risk",
                       F.when(F.datediff(F.current_date(), F.col("last_order_date")) > 90, "High")
                        .when(F.datediff(F.current_date(), F.col("last_order_date")) > 45, "Medium")
                        .otherwise("Low"))
        risks = {r["customer_id"]: r["churn_risk"] for r in result.collect()}
        assert risks["C001"] == "High"
        assert risks["C002"] == "Medium"
        assert risks["C003"] == "Low"
