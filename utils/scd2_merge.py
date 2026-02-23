"""
utils/scd2_merge.py
-------------------
Reusable SCD Type 2 MERGE utility for Databricks Delta Lake.
Handles slowly changing dimension updates with full history tracking.

Author: Sai Teja | Senior Databricks Data Engineer
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DateType
from delta.tables import DeltaTable
from typing import List, Optional
import logging

logger = logging.getLogger("SCD2Merge")


def apply_scd2_merge(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    pk_cols: List[str],
    tracked_cols: List[str],
    effective_start_col: str = "_effective_start",
    effective_end_col: str   = "_effective_end",
    is_current_col: str      = "_is_current",
    end_date_sentinel: str   = "9999-12-31",
) -> dict:
    """
    Apply SCD Type 2 merge to a Delta table.

    Handles:
    - New records → INSERT as current (is_current=True)
    - Changed records → expire old row, INSERT new current row
    - Unchanged records → no-op

    Args:
        spark:               SparkSession
        source_df:           Incoming DataFrame with new/changed records
        target_table:        Full Delta table name (catalog.schema.table)
        pk_cols:             Primary key columns for matching
        tracked_cols:        Columns that trigger a new SCD2 row when changed
        effective_start_col: Column name for the effective start date
        effective_end_col:   Column name for the effective end date
        is_current_col:      Column name for current row flag
        end_date_sentinel:   Sentinel date value for active records

    Returns:
        dict with merge statistics
    """
    today = F.current_date()

    # ── Prepare source with SCD2 columns ──────────────────────────────────────
    source = source_df \
        .withColumn(effective_start_col, today) \
        .withColumn(effective_end_col,   F.lit(end_date_sentinel).cast(DateType())) \
        .withColumn(is_current_col,      F.lit(True)) \
        .withColumn("_hash",
            F.sha2(F.concat_ws("|", *[F.col(c) for c in tracked_cols]), 256))

    # ── Build merge condition ─────────────────────────────────────────────────
    pk_match  = " AND ".join([f"target.{c} = source.{c}" for c in pk_cols])
    merge_cond = f"({pk_match}) AND target.{is_current_col} = true"

    # ── Expire changed rows ───────────────────────────────────────────────────
    dt = DeltaTable.forName(spark, target_table)

    dt.alias("target").merge(
        source.alias("source"),
        merge_cond
    ).whenMatchedUpdate(
        condition="target._hash != source._hash",
        set={
            effective_end_col: F.expr("current_date() - interval 1 day"),
            is_current_col:    F.lit(False),
        }
    ).execute()

    # ── Insert new / changed rows ─────────────────────────────────────────────
    existing = spark.table(target_table) \
        .filter(F.col(is_current_col)) \
        .select(*pk_cols, "_hash")

    new_rows = source.join(
        existing, on=pk_cols, how="left_anti"
    ).union(
        source.join(existing, on=pk_cols, how="inner")
              .filter(F.col("source._hash") != F.col("existing._hash"))
              .drop("existing._hash")
    )

    row_count = new_rows.count()
    if row_count > 0:
        new_rows.drop("_hash") \
            .write.format("delta").mode("append").saveAsTable(target_table)

    logger.info(f"[SCD2] {target_table}: {row_count} new/changed rows inserted")

    return {
        "table": target_table,
        "new_or_changed_rows": row_count,
    }
