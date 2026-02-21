"""
utils/delta_utils.py
--------------------
Delta Lake helper utilities — optimize, vacuum, table health checks.
Author: Sai Teja | Senior Databricks Data Engineer
"""

from pyspark.sql import SparkSession
from typing import List, Optional
import logging

logger = logging.getLogger("DeltaUtils")


def optimize_table(
    spark: SparkSession,
    table: str,
    zorder_cols: Optional[List[str]] = None,
) -> None:
    """
    Run OPTIMIZE on a Delta table with optional Z-ORDER.

    Args:
        spark:       SparkSession instance
        table:       Full table name (catalog.schema.table)
        zorder_cols: Columns to Z-ORDER by for data skipping
    """
    if zorder_cols:
        cols = ", ".join(zorder_cols)
        sql = f"OPTIMIZE {table} ZORDER BY ({cols})"
    else:
        sql = f"OPTIMIZE {table}"

    logger.info(f"[OPTIMIZE] Running: {sql}")
    spark.sql(sql)
    logger.info(f"[OPTIMIZE] Done: {table}")


def vacuum_table(
    spark: SparkSession,
    table: str,
    retain_hours: int = 168,  # 7 days default
) -> None:
    """
    Run VACUUM to remove old Delta snapshots.

    Args:
        spark:        SparkSession instance
        table:        Full table name
        retain_hours: Retention window in hours (default: 168 = 7 days)
    """
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    sql = f"VACUUM {table} RETAIN {retain_hours} HOURS"
    logger.info(f"[VACUUM] Running: {sql}")
    spark.sql(sql)
    logger.info(f"[VACUUM] Done: {table}")


def get_table_history(spark: SparkSession, table: str, limit: int = 10):
    """Return the Delta transaction log history for a table."""
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT {limit}")


def enable_cdf(spark: SparkSession, table: str) -> None:
    """Enable Change Data Feed on a Delta table for CDC downstream consumers."""
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    logger.info(f"[CDF] Enabled on {table}")


def table_row_count(spark: SparkSession, table: str) -> int:
    """Return the current row count of a Delta table."""
    return spark.sql(f"SELECT COUNT(*) as cnt FROM {table}").collect()[0]["cnt"]


def restore_table(spark: SparkSession, table: str, version: int) -> None:
    """Restore a Delta table to a previous version (time travel)."""
    sql = f"RESTORE TABLE {table} TO VERSION AS OF {version}"
    logger.info(f"[RESTORE] {table} → version {version}")
    spark.sql(sql)
    logger.info(f"[RESTORE] Done.")
