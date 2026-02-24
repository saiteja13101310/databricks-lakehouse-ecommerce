"""
Unit Tests — Silver Layer Transformations
Tests SCD2, PII masking, and data quality logic.
"""

import pytest
from datetime import date, timedelta
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .master("local[2]") \
        .appName("SilverTests") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()


class TestPIIMasking:
    def test_email_masking_hides_username(self, spark):
        data = [("cust1", "john.doe@gmail.com")]
        df = spark.createDataFrame(data, ["id", "email"])
        result = df.withColumn("email_masked",
            F.concat(
                F.substring(F.col("email"), 1, 3),
                F.lit("***@"),
                F.regexp_extract(F.col("email"), r"@(.+)$", 1)
            ))
        row = result.first()
        assert "***" in row["email_masked"]
        assert "gmail.com" in row["email_masked"]
        assert "john.doe" not in row["email_masked"]

    def test_email_domain_preserved(self, spark):
        data = [("c1", "user@company.org")]
        df = spark.createDataFrame(data, ["id", "email"])
        result = df.withColumn("domain", F.regexp_extract("email", r"@(.+)$", 1))
        assert result.first()["domain"] == "company.org"

    def test_phone_masking(self, spark):
        data = [("c1", "+1-555-9876")]
        df = spark.createDataFrame(data, ["id", "phone"])
        result = df.withColumn("phone_masked",
            F.concat(
                F.substring(F.col("phone"), 1, 6),
                F.lit("****"),
                F.substring(F.col("phone"), -2, 2)
            ))
        row = result.first()
        assert "****" in row["phone_masked"]
        assert "9876" not in row["phone_masked"]


class TestMarginCalculation:
    def test_margin_correct(self, spark):
        data = [("P001", 80.0, 200.0)]
        df = spark.createDataFrame(data, ["id", "cost", "price"])
        result = df.withColumn("margin",
            F.round((F.col("price") - F.col("cost")) / F.col("price") * 100, 2))
        assert result.first()["margin"] == 60.0

    def test_high_margin_band(self, spark):
        data = [(1, 65.0), (2, 40.0), (3, 20.0)]
        df = spark.createDataFrame(data, ["id", "margin"])
        result = df.withColumn("band",
            F.when(F.col("margin") >= 50, "High")
             .when(F.col("margin") >= 30, "Medium")
             .otherwise("Low"))
        bands = {r["id"]: r["band"] for r in result.collect()}
        assert bands[1] == "High"
        assert bands[2] == "Medium"
        assert bands[3] == "Low"

    def test_price_tier_premium(self, spark):
        data = [("A", 600.0), ("B", 150.0), ("C", 30.0)]
        df = spark.createDataFrame(data, ["id", "price"])
        result = df.withColumn("tier",
            F.when(F.col("price") >= 500, "Premium")
             .when(F.col("price") >= 100, "Mid-Range")
             .otherwise("Budget"))
        tiers = {r["id"]: r["tier"] for r in result.collect()}
        assert tiers["A"] == "Premium"
        assert tiers["B"] == "Mid-Range"
        assert tiers["C"] == "Budget"


class TestDataDeduplication:
    def test_dedup_on_composite_key(self, spark):
        data = [
            ("ORD1", "2024-01-01", 100.0),
            ("ORD1", "2024-01-01", 100.0),  # duplicate
            ("ORD2", "2024-01-02", 200.0),
        ]
        df = spark.createDataFrame(data, ["order_id", "order_date", "amount"])
        result = df.dropDuplicates(["order_id"])
        assert result.count() == 2

    def test_null_pk_filtered(self, spark):
        data = [("ORD1",), (None,), ("ORD3",)]
        df = spark.createDataFrame(data, ["order_id"])
        result = df.filter(F.col("order_id").isNotNull())
        assert result.count() == 2


class TestDeltaUtilities:
    def test_hash_change_detection(self, spark):
        """SCD2 hash should differ when tracked column changes."""
        old = spark.createDataFrame([("C1", "Standard", "US")], ["id", "segment", "country"])
        new = spark.createDataFrame([("C1", "Premium",  "US")], ["id", "segment", "country"])
        old_h = old.withColumn("h", F.sha2(F.concat_ws("|", "segment", "country"), 256))
        new_h = new.withColumn("h", F.sha2(F.concat_ws("|", "segment", "country"), 256))
        assert old_h.first()["h"] != new_h.first()["h"]

    def test_hash_no_change(self, spark):
        """Same data → same hash (no SCD2 update needed)."""
        df1 = spark.createDataFrame([("C1", "Standard")], ["id", "segment"])
        df2 = spark.createDataFrame([("C1", "Standard")], ["id", "segment"])
        h1 = df1.withColumn("h", F.sha2("segment", 256)).first()["h"]
        h2 = df2.withColumn("h", F.sha2("segment", 256)).first()["h"]
        assert h1 == h2
