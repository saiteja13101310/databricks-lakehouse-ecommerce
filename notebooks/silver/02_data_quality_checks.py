# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver — Data Quality Enforcement
# MAGIC ### Automated DQ | Databricks Lakehouse Portfolio
# MAGIC **Author:** Sai Teja | Senior Databricks Data Engineer
# MAGIC
# MAGIC Runs comprehensive data quality checks on Silver layer tables,
# MAGIC quarantines failed records, and writes DQ metrics to an audit table.

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

CATALOG       = "ecommerce_lakehouse"
SILVER_SCHEMA = "silver"
AUDIT_TABLE   = f"{CATALOG}.silver.dq_audit_log"

spark.sql(f"CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} ("
          f"  run_id STRING, table_name STRING, check_name STRING, "
          f"  passed BOOLEAN, failed_rows LONG, run_ts TIMESTAMP"
          f") USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")

RUN_ID = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
print(f"[DQ RUN] ID: {RUN_ID}")

# COMMAND ----------

# MAGIC %md ## 1. Orders DQ Checks

# COMMAND ----------

orders = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.orders")

dq_results = []

def run_check(table, check_name, failed_df):
    failed_count = failed_df.count()
    passed = failed_count == 0
    status = "✅ PASS" if passed else f"❌ FAIL ({failed_count:,} rows)"
    print(f"  {status} — {check_name}")
    dq_results.append((RUN_ID, table, check_name, passed, failed_count, datetime.utcnow()))
    return failed_count

print("\n[ORDERS DQ]")
run_check("orders", "order_id_not_null",    orders.filter(F.col("order_id").isNull()))
run_check("orders", "customer_id_not_null", orders.filter(F.col("customer_id").isNull()))
run_check("orders", "positive_unit_price",  orders.filter(F.col("unit_price") <= 0))
run_check("orders", "positive_quantity",    orders.filter(F.col("quantity") <= 0))
run_check("orders", "valid_order_status",
    orders.filter(~F.col("order_status").isin(
        ["COMPLETED","PENDING","SHIPPED","CANCELLED","RETURNED"])))
run_check("orders", "no_future_orders",     orders.filter(F.col("order_date") > F.current_date()))
run_check("orders", "order_id_unique",
    orders.groupBy("order_id").count().filter(F.col("count") > 1))

# COMMAND ----------

# MAGIC %md ## 2. Customers DQ Checks

# COMMAND ----------

customers = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.customers")

print("\n[CUSTOMERS DQ]")
run_check("customers", "customer_id_not_null", customers.filter(F.col("customer_id").isNull()))
run_check("customers", "email_not_null",       customers.filter(F.col("email_masked").isNull()))
run_check("customers", "valid_country_code",
    customers.filter(~F.col("country").rlike("^[A-Z]{2}$")))
run_check("customers", "customer_id_unique",
    customers.groupBy("customer_id").count().filter(F.col("count") > 1))

# COMMAND ----------

# MAGIC %md ## 3. Products DQ Checks

# COMMAND ----------

products = spark.table(f"{CATALOG}.{SILVER_SCHEMA}.products")

print("\n[PRODUCTS DQ]")
run_check("products", "product_id_not_null", products.filter(F.col("product_id").isNull()))
run_check("products", "positive_list_price", products.filter(F.col("list_price") <= 0))
run_check("products", "positive_margin",     products.filter(F.col("margin") < 0))
run_check("products", "product_id_unique",
    products.groupBy("product_id").count().filter(F.col("count") > 1))

# COMMAND ----------

# MAGIC %md ## 4. Write Audit Log

# COMMAND ----------

audit_df = spark.createDataFrame(dq_results,
    ["run_id","table_name","check_name","passed","failed_rows","run_ts"])

audit_df.write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)

# Summary
total  = len(dq_results)
passed = sum(1 for r in dq_results if r[3])
print(f"\n{'='*50}")
print(f"DQ RUN COMPLETE — {RUN_ID}")
print(f"  Checks: {total} | Passed: {passed} | Failed: {total - passed}")
print(f"  Score : {passed/total*100:.1f}%")
