"""
utils/data_quality.py
---------------------
Reusable data quality check utilities for Databricks Lakehouse pipelines.
Author: Sai Teja | Senior Databricks Data Engineer
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from typing import List, Dict, Optional
import logging

logger = logging.getLogger("DataQuality")


class DataQualityChecker:
    """
    Centralized data quality checks for Medallion Architecture layers.
    Supports null checks, uniqueness, range validation, and referential integrity.
    """

    def __init__(self, df: DataFrame, table_name: str):
        self.df = df
        self.table_name = table_name
        self.results: List[Dict] = []

    def check_not_null(self, columns: List[str]) -> "DataQualityChecker":
        """Ensure specified columns contain no null values."""
        for col in columns:
            null_count = self.df.filter(F.col(col).isNull()).count()
            self.results.append({
                "check": f"not_null:{col}",
                "table": self.table_name,
                "passed": null_count == 0,
                "failed_rows": null_count,
            })
            if null_count > 0:
                logger.warning(f"[DQ] {self.table_name}.{col} has {null_count} nulls")
        return self

    def check_unique(self, columns: List[str]) -> "DataQualityChecker":
        """Ensure specified columns (or column combos) are unique."""
        total = self.df.count()
        distinct = self.df.dropDuplicates(columns).count()
        dupes = total - distinct
        self.results.append({
            "check": f"unique:{'+'.join(columns)}",
            "table": self.table_name,
            "passed": dupes == 0,
            "failed_rows": dupes,
        })
        return self

    def check_range(self, column: str, min_val=None, max_val=None) -> "DataQualityChecker":
        """Validate numeric column falls within expected range."""
        condition = F.lit(True)
        if min_val is not None:
            condition = condition & (F.col(column) >= min_val)
        if max_val is not None:
            condition = condition & (F.col(column) <= max_val)
        failed = self.df.filter(~condition).count()
        self.results.append({
            "check": f"range:{column}[{min_val},{max_val}]",
            "table": self.table_name,
            "passed": failed == 0,
            "failed_rows": failed,
        })
        return self

    def check_accepted_values(self, column: str, values: List) -> "DataQualityChecker":
        """Ensure column only contains values from an approved list."""
        failed = self.df.filter(~F.col(column).isin(values)).count()
        self.results.append({
            "check": f"accepted_values:{column}",
            "table": self.table_name,
            "passed": failed == 0,
            "failed_rows": failed,
        })
        return self

    def check_referential_integrity(
        self, fk_col: str, ref_df: DataFrame, ref_col: str
    ) -> "DataQualityChecker":
        """Check that FK values exist in the reference table."""
        orphans = self.df.join(
            ref_df.select(ref_col), self.df[fk_col] == ref_df[ref_col], how="left_anti"
        ).count()
        self.results.append({
            "check": f"referential_integrity:{fk_col}",
            "table": self.table_name,
            "passed": orphans == 0,
            "failed_rows": orphans,
        })
        return self

    def summary(self) -> Dict:
        """Return a summary of all DQ checks."""
        total  = len(self.results)
        passed = sum(1 for r in self.results if r["passed"])
        failed = total - passed
        score  = round(passed / total * 100, 1) if total > 0 else 0.0

        print(f"\n{'='*50}")
        print(f"DQ REPORT — {self.table_name}")
        print(f"{'='*50}")
        print(f"  Total Checks : {total}")
        print(f"  Passed       : {passed}")
        print(f"  Failed       : {failed}")
        print(f"  DQ Score     : {score}%")
        for r in self.results:
            status = "✅" if r["passed"] else f"❌ ({r['failed_rows']} rows)"
            print(f"  {status} {r['check']}")
        return {"table": self.table_name, "score": score, "passed": passed, "failed": failed}
