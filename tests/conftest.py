"""
conftest.py
-----------
Shared pytest fixtures for Databricks Lakehouse unit tests.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Session-scoped SparkSession for all tests."""
    return (
        SparkSession.builder
            .master("local[*]")
            .appName("LakehouseTests")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.default.parallelism", "4")
            .config("spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .getOrCreate()
    )


@pytest.fixture
def sample_orders(spark):
    """Sample orders DataFrame for testing."""
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
    schema = StructType([
        StructField("order_id",     StringType(), True),
        StructField("customer_id",  StringType(), True),
        StructField("product_id",   StringType(), True),
        StructField("quantity",     IntegerType(), True),
        StructField("unit_price",   DoubleType(),  True),
        StructField("order_status", StringType(), True),
        StructField("order_date",   StringType(), True),
    ])
    data = [
        ("ORD-001", "C0001", "P001", 2, 49.99, "completed", "2024-03-15"),
        ("ORD-002", "C0002", "P002", 1, 199.0, "completed", "2024-03-15"),
        ("ORD-003", "C0001", "P003", 3, 9.99,  "cancelled", "2024-03-16"),
        ("ORD-004", "C0003", "P001", 1, 49.99, "pending",   "2024-03-16"),
        ("ORD-005", "C0002", "P004", 2, 75.0,  "shipped",   "2024-03-17"),
    ]
    return spark.createDataFrame(data, schema)


@pytest.fixture
def sample_customers(spark):
    """Sample customers DataFrame for testing."""
    data = [
        ("C0001", "Alice",  "Smith",  "alice.smith@gmail.com",  "US", "Premium"),
        ("C0002", "Bob",    "Jones",  "bob.jones@outlook.com",  "CA", "Standard"),
        ("C0003", "Carlos", "Garcia", "carlos.g@yahoo.com",     "US", "VIP"),
    ]
    return spark.createDataFrame(data, ["customer_id","first_name","last_name","email","country","segment"])
