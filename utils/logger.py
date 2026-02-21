"""
utils/logger.py
---------------
Centralized logging configuration for Databricks Lakehouse pipelines.
Author: Sai Teja | Senior Databricks Data Engineer
"""

import logging
import sys
from datetime import datetime


def get_logger(name: str, level: str = "INFO") -> logging.Logger:
    """
    Get a configured logger instance with consistent formatting.

    Args:
        name:  Logger name (typically the notebook/module name)
        level: Log level — DEBUG, INFO, WARNING, ERROR

    Returns:
        Configured Logger instance
    """
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger  # Avoid duplicate handlers in Databricks

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    ))
    logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class PipelineLogger:
    """
    Structured pipeline logger that tracks stage timings and row counts
    for Medallion Architecture audit trails.
    """

    def __init__(self, pipeline_name: str):
        self.pipeline_name = pipeline_name
        self.logger = get_logger(pipeline_name)
        self.stages = []
        self.start_time = datetime.utcnow()

    def log_stage(self, stage: str, input_rows: int, output_rows: int, status: str = "SUCCESS"):
        elapsed = (datetime.utcnow() - self.start_time).total_seconds()
        self.stages.append({
            "stage": stage,
            "input_rows": input_rows,
            "output_rows": output_rows,
            "dropped_rows": input_rows - output_rows,
            "status": status,
            "elapsed_sec": round(elapsed, 2),
        })
        self.logger.info(
            f"[{stage}] {status} | in={input_rows:,} out={output_rows:,} "
            f"dropped={input_rows - output_rows:,} | {elapsed:.1f}s"
        )

    def summary(self):
        self.logger.info(f"{'='*60}")
        self.logger.info(f"PIPELINE SUMMARY — {self.pipeline_name}")
        self.logger.info(f"{'='*60}")
        for s in self.stages:
            self.logger.info(
                f"  {s['stage']:<30} {s['status']:<10} "
                f"rows={s['output_rows']:>8,}  dropped={s['dropped_rows']:>6,}"
            )
        total_elapsed = (datetime.utcnow() - self.start_time).total_seconds()
        self.logger.info(f"  Total elapsed: {total_elapsed:.1f}s")
