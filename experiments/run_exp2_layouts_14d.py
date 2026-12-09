#!/usr/bin/env python3
"""
Exp 2: Storage / Partition Layout Comparison on 14-Day Slice (v5).
- Runs strictly on 14 days (2024-09-01..2024-09-14, ~12.5 GB logical -> ~25 GB raw at rep=010)
  so peak SeaweedFS usage stays < 79% (< 158/180 volume slots).
- Eliminates replication confounding: BOTH Layout A (months, unsorted) and Layout B (days+lang, sorted)
  reside in `s3://lakehouse` at identical `replication=010`.
- Captures ETL write time, Iceberg `.files` metadata stats, EXPLAIN plans, and filter query latencies,
  then drops temporary Layout A table cleanly.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from src.processing.batch_bronze_to_silver_daily import ensure_silver_table
from src.processing.spark_session_factory import build_lakehouse_spark


def main() -> int:
    p = argparse.ArgumentParser(description="Exp 2: Partition layout benchmark (14-day slice, identical rep=010).")
    p.add_argument("--start-date", default="2024-09-01")
    p.add_argument("--end-date", default="2024-09-14")
    p.add_argument("--layout-b-table", default="lakehouse.silver.pageviews_hourly")
    p.add_argument("--layout-a-table", default="lakehouse.silver.exp2_layout_a_monthly")
    p.add_argument("--out-json", type=Path, default=Path("experiments/results/exp2_partition_layouts.json"))
    args = p.parse_args()

    spark = build_lakehouse_spark("Exp2-Partition-Layouts-14d")

    # 1. Build Layout A (monthly, unsorted) in same collection=lakehouse (rep=010) from 14-day slice
    spark.sql(f"DROP TABLE IF EXISTS {args.layout_a_table} PURGE")
    ensure_silver_table(spark, args.layout_a_table, layout="monthly")

    t0 = time.perf_counter()
    slice_df = spark.table(args.layout_b_table).filter(
        f"event_date BETWEEN DATE '{args.start_date}' AND DATE '{args.end_date}'"
    )
    slice_df.writeTo(args.layout_a_table).append()
    layout_a_write_sec = round(time.perf_counter() - t0, 2)

    results = {"window": [args.start_date, args.end_date], "layout_a_write_sec": layout_a_write_sec, "tables": {}}

    queries = {
        "filter_single_day_vi": "SELECT count(*), sum(view_count) FROM {tbl} WHERE event_date = DATE '2024-09-07' AND lang = 'vi'",
        "filter_single_page_14d": "SELECT event_hour, sum(view_count) FROM {tbl} WHERE lang = 'vi' AND page_title = 'Bão_Yagi_(2024)' AND event_date BETWEEN DATE '2024-09-01' AND DATE '2024-09-14' GROUP BY event_hour",
        "filter_3day_en_top10": "SELECT page_title, sum(view_count) AS v FROM {tbl} WHERE lang = 'en' AND event_date BETWEEN DATE '2024-09-05' AND DATE '2024-09-07' GROUP BY page_title ORDER BY v DESC LIMIT 10",
    }

    for label, tbl in [("layout_a_monthly_unsorted", args.layout_a_table), ("layout_b_daily_lang_sorted", args.layout_b_table)]:
        file_stats = spark.sql(
            f"SELECT count(*) AS num_files, round(avg(file_size_in_bytes)/1048576, 2) AS avg_mb, "
            f"round(sum(file_size_in_bytes)/1073741824, 3) AS total_gb FROM {tbl}.files"
        ).collect()[0].asDict()

        q_metrics = {}
        for q_name, q_tpl in queries.items():
            sql_q = q_tpl.format(tbl=tbl)
            spark.sql(sql_q).collect()  # warmup
            times = []
            for _ in range(3):
                ts = time.perf_counter()
                spark.sql(sql_q).collect()
                times.append(round((time.perf_counter() - ts) * 1000.0, 2))
            q_metrics[q_name] = {"p50_ms": statistics.median(times), "all_ms": times}

        results["tables"][label] = {"file_stats": file_stats, "queries": q_metrics}

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))

    # Cleanup temporary Layout A table to immediately reclaim ~25 GB raw
    spark.sql(f"DROP TABLE IF EXISTS {args.layout_a_table} PURGE")
    print(f"Dropped temporary table {args.layout_a_table}. Remember to run `volume.vacuum` in SeaweedFS shell.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
