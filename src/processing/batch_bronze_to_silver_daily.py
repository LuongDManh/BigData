#!/usr/bin/env python3
"""
Daily Incremental Bronze -> Silver Iceberg ETL (aligned with implementation_plan.md v5).
Processes 1 day (24 hourly `.gz` files) per iteration using dynamic partition overwrite
(`overwritePartitions`), keeping peak shuffle < 1.5 GB/job (safely inside 68 GB /data/spark-local)
and ensuring full idempotency on re-runs.
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os

from pyspark.sql import SparkSession, functions as F

from src.processing.common_transforms import parse_raw_wikimedia_text_lines
from src.processing.spark_session_factory import build_lakehouse_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("batch_bronze_to_silver_daily")

BRONZE_BUCKET = os.getenv("BRONZE_BUCKET", "bronze")


def ensure_silver_table(spark: SparkSession, table_name: str, layout: str = "daily_lang") -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    if layout == "monthly":
        partition_clause = "PARTITIONED BY (months(event_hour))"
    else:
        partition_clause = "PARTITIONED BY (days(event_hour), lang)"

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            event_hour      TIMESTAMP,
            event_date      DATE,
            lang            STRING,
            access_type     STRING,
            page_title      STRING,
            is_system_page  BOOLEAN,
            view_count      INT
        )
        USING iceberg
        {partition_clause}
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd',
            'write.target-file-size-bytes' = '134217728'
        )
        """
    )


def process_day_window(
    spark: SparkSession,
    days: list[dt.date],
    table_name: str,
    local_sort: bool = True,
) -> int:
    day_prefixes = [
        f"s3a://{BRONZE_BUCKET}/pageviews/"
        f"year={day:%Y}/month={day:%m}/day={day:%d}/pageviews-{day:%Y%m%d}-*0000.gz"
        for day in days
    ]
    logger.info("Reading %d Bronze day(s) [%s .. %s]", len(days), days[0].isoformat(), days[-1].isoformat())

    raw_df = spark.read.text(day_prefixes)
    ts_str = F.regexp_extract(F.input_file_name(), r"pageviews-(\d{8}-\d{2})0000\.gz", 1)
    event_hour_col = F.to_timestamp(ts_str, "yyyyMMdd-HH")

    silver_df = parse_raw_wikimedia_text_lines(raw_df, event_hour_col)
    if local_sort:
        num_parts = min(64, max(16, len(days) * 4))
        silver_df = silver_df.repartition(num_parts, "event_date", "lang").sortWithinPartitions("lang", "page_title")

    silver_df.writeTo(table_name).overwritePartitions()
    logger.info(
        "Committed %d day(s) [%s .. %s] into %s via atomic overwritePartitions.",
        len(days),
        days[0].isoformat(),
        days[-1].isoformat(),
        table_name,
    )
    return 0


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Daily / Multi-day incremental Bronze -> Silver Iceberg ETL.")
    p.add_argument("--start-date", required=True, help="Start date inclusive (YYYY-MM-DD)")
    p.add_argument("--end-date", required=True, help="End date inclusive (YYYY-MM-DD)")
    p.add_argument("--batch-days", type=int, default=1, help="Days per Spark commit (1 for daily DAG, 7 for 1-year backfill)")
    p.add_argument("--table", default="lakehouse.silver.pageviews_hourly")
    p.add_argument("--layout", choices=["daily_lang", "monthly"], default="daily_lang")
    p.add_argument("--no-local-sort", action="store_true", help="Disable local sort (used for Exp 2 Layout A)")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    batch_days = max(1, args.batch_days)
    spark = build_lakehouse_spark(f"Bronze-To-Silver-{args.start_date}-{args.end_date}")
    ensure_silver_table(spark, args.table, layout=args.layout)

    cur = dt.datetime.strptime(args.start_date, "%Y-%m-%d").date()
    end = dt.datetime.strptime(args.end_date, "%Y-%m-%d").date()
    while cur <= end:
        window = []
        for _ in range(batch_days):
            if cur <= end:
                window.append(cur)
                cur += dt.timedelta(days=1)
        process_day_window(spark, window, args.table, local_sort=not args.no_local_sort)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
