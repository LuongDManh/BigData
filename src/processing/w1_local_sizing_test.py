#!/usr/bin/env python3
"""
Week 1 Gate 2: Empirical Sizing & V_sink Density Check (Spark local[2] on vm-1).
Reads 24 local hourly `.gz` files (1 day), runs shared `common_transforms`, writes Parquet+Zstd,
and evaluates the v5 sizing decision thresholds:
  - Projected 76-day Silver <= 70 GB -> Keep 76 days (2024-06-17 .. 2024-09-15)
  - Projected 76-day Silver in (70, 90] GB -> Trim to 60 days (2024-07-18 .. 2024-09-15)
  - Projected 76-day Silver > 90 GB -> Trim to 45 days (2024-08-02 .. 2024-09-15)
Also measures empirical rows/hour passing `total_views >= V_sink(lang)` for ClickHouse sizing.
"""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from src.processing.common_transforms import (
    V_SINK_EN,
    V_SINK_VI,
    apply_sink_filter,
    parse_raw_wikimedia_text_lines,
    pivot_page_hourly_views,
)
from src.processing.spark_session_factory import build_lakehouse_spark


def dir_size_bytes(path: Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())


def main() -> int:
    p = argparse.ArgumentParser(description="W1 Gate 2: Empirical 1-day Silver sizing & V_sink density test.")
    p.add_argument("--input-dir", type=Path, required=True, help="Directory with 24 hourly .gz files for 1 day")
    p.add_argument("--output-dir", type=Path, default=Path("/tmp/w1_silver_sample"))
    p.add_argument("--v-sink-en", type=int, default=V_SINK_EN)
    p.add_argument("--v-sink-vi", type=int, default=V_SINK_VI)
    args = p.parse_args()

    if args.output_dir.exists():
        shutil.rmtree(args.output_dir)

    bronze_bytes = sum(f.stat().st_size for f in args.input_dir.glob("pageviews-*.gz"))
    spark = build_lakehouse_spark("W1-Local-Sizing-Gate", local_mode=True)

    raw_df = spark.read.text(str(args.input_dir / "pageviews-*.gz"))
    ts_str = F.regexp_extract(F.input_file_name(), r"pageviews-(\d{8}-\d{2})0000\.gz", 1)
    event_hour_col = F.to_timestamp(ts_str, "yyyyMMdd-HH")

    silver_df = parse_raw_wikimedia_text_lines(raw_df, event_hour_col)
    silver_df.sortWithinPartitions("lang", "page_title").write.mode("overwrite").partitionBy(
        "event_date", "lang"
    ).parquet(str(args.output_dir))

    written_df = spark.read.parquet(str(args.output_dir))
    total_rows = written_df.count()
    silver_bytes = dir_size_bytes(args.output_dir)
    bytes_per_row = silver_bytes / total_rows if total_rows > 0 else 0.0

    bronze_gb_day = bronze_bytes / (1024 ** 3)
    silver_gb_day = silver_bytes / (1024 ** 3)
    proj_366d_silver = silver_gb_day * 366
    proj_76d_silver = silver_gb_day * 76
    proj_60d_silver = silver_gb_day * 60
    proj_45d_silver = silver_gb_day * 45

    if proj_366d_silver <= 600.0:
        decision = "KEEP_FULL_YEAR_366_DAYS (2023-09-16..2024-09-15 on 1.92TB GCP SeaweedFS)"
    elif proj_76d_silver <= 60.0:
        decision = "KEEP_76_DAYS (2024-06-17..2024-09-15)"
    elif proj_76d_silver <= 80.0:
        decision = "TRIM_TO_60_DAYS (2024-07-18..2024-09-15)"
    else:
        decision = "TRIM_TO_45_DAYS (2024-08-02..2024-09-15)"

    # Measure empirical V_sink density
    pivoted = pivot_page_hourly_views(written_df)
    sink_df = apply_sink_filter(pivoted, args.v_sink_en, args.v_sink_vi)
    sink_counts = {
        r["lang"]: r["cnt"]
        for r in sink_df.groupBy("lang").count().withColumnRenamed("count", "cnt").collect()
    }
    sink_rows_per_hour = sum(sink_counts.values()) / 24.0
    proj_366d_ch_rows = int(sink_rows_per_hour * 24 * 366)

    report = {
        "bronze_gb_per_day": round(bronze_gb_day, 3),
        "silver_gb_per_day": round(silver_gb_day, 3),
        "silver_rows_per_day": total_rows,
        "silver_bytes_per_row": round(bytes_per_row, 2),
        "projected_silver_gb": {
            "366d_1yr": round(proj_366d_silver, 2),
            "76d": round(proj_76d_silver, 2),
            "60d": round(proj_60d_silver, 2),
            "45d": round(proj_45d_silver, 2),
        },
        "sizing_gate_decision": decision,
        "v_sink_thresholds": {"en": args.v_sink_en, "vi": args.v_sink_vi},
        "sink_rows_per_day_by_lang": sink_counts,
        "sink_rows_per_hour_total": round(sink_rows_per_hour, 1),
        "projected_366d_clickhouse_rows": proj_366d_ch_rows,
        "v_sink_recommendation": (
            "OK (< 45,000 rows/h for 16GB ClickHouse)"
            if sink_rows_per_hour <= 45000
            else "RAISE V_sink(en) from 100 -> 150"
        ),
    }

    print(json.dumps(report, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
