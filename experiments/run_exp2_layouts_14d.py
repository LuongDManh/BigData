#!/usr/bin/env python3
"""
Exp 2: Storage / Partition Layout Comparison on Identical 14-Day Slice (aligned with v7).
- Strictly SEQUENTIAL temporary table lifecycle (at most +25 GB raw at any point in time):
    1) Measure Layout B (days(event_hour), lang + local sort page_title) 14-day write time into scratch table,
       immediately DROP PURGE scratch table, and query existing Layout B slice.
    2) Create & write Layout A (months(event_hour), unsorted) on the exact same 14-day slice, measure
       `.files` stats, EXPLAIN FORMATTED plans, and P50/P95 latencies, then immediately DROP PURGE Layout A.
- Filters explicitly on `event_hour` so Iceberg v2 hidden partition transforms (`days(event_hour)` vs
  `months(event_hour)`) genuinely trigger manifest-level partition pruning!
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession

from src.processing.batch_bronze_to_silver_daily import ensure_silver_table
from src.processing.spark_session_factory import build_lakehouse_spark


def safe_drop_table(spark: SparkSession, tbl: str) -> None:
    """Drop table without client-side PURGE to avoid Lakekeeper v0.15 S3V4RestSigner race."""
    try:
        spark.sql(f"DROP TABLE IF EXISTS {tbl}")
    except Exception as exc:
        print(f"WARN: DROP TABLE {tbl} raised (non-fatal): {exc}")


def benchmark_table(
    spark: SparkSession,
    tbl: str,
    file_filter: str,
    queries: dict[str, str],
) -> dict:
    file_stats = spark.sql(
        f"SELECT count(*) AS num_files, round(avg(file_size_in_bytes)/1048576, 2) AS avg_mb, "
        f"round(sum(file_size_in_bytes)/1073741824, 3) AS total_gb FROM {tbl}.files WHERE {file_filter}"
    ).collect()[0].asDict()

    q_metrics = {}
    for q_name, q_tpl in queries.items():
        sql_q = q_tpl.format(tbl=tbl)
        explain_plan = spark.sql(f"EXPLAIN FORMATTED {sql_q}").collect()[0][0][:1500]
        spark.sql(sql_q).collect()  # warmup
        times = []
        for _ in range(5):
            ts = time.perf_counter()
            spark.sql(sql_q).collect()
            times.append(round((time.perf_counter() - ts) * 1000.0, 2))
        times.sort()
        p50 = statistics.median(times)
        p95 = times[min(len(times) - 1, int(0.95 * len(times)))]
        q_metrics[q_name] = {"p50_ms": p50, "p95_ms": p95, "all_ms": times, "explain_snippet": explain_plan}

    return {"file_stats_14d": file_stats, "queries": q_metrics}


def main() -> int:
    p = argparse.ArgumentParser(description="Exp 2: Sequential 14-day Partition Layout Benchmark (same rep=010).")
    p.add_argument("--start-date", default="2024-09-01")
    p.add_argument("--end-date", default="2024-09-14")
    p.add_argument("--layout-b-table", default="lakehouse.silver.pageviews_hourly")
    p.add_argument("--layout-a-table", default="lakehouse.silver.exp2_layout_a_monthly")
    p.add_argument("--out-json", type=Path, default=Path("experiments/results/exp2_partition_layouts.json"))
    args = p.parse_args()

    spark = build_lakehouse_spark("Exp2-Partition-Layouts-14d")

    # Predicates use `event_hour` directly to activate Iceberg hidden partition pruning on days(event_hour) / months(event_hour)
    queries = {
        "filter_single_day_vi": (
            "SELECT count(*), sum(view_count) FROM {tbl} "
            "WHERE event_hour >= TIMESTAMP '2024-09-07 00:00:00' "
            "AND event_hour < TIMESTAMP '2024-09-08 00:00:00' AND lang = 'vi'"
        ),
        "filter_single_page_14d": (
            "SELECT event_hour, sum(view_count) FROM {tbl} "
            "WHERE lang = 'vi' AND page_title = 'Bão_Yagi_(2024)' "
            f"AND event_hour >= TIMESTAMP '{args.start_date} 00:00:00' "
            f"AND event_hour <= TIMESTAMP '{args.end_date} 23:00:00' GROUP BY event_hour"
        ),
        "filter_3day_en_top10": (
            "SELECT page_title, sum(view_count) AS v FROM {tbl} "
            "WHERE lang = 'en' AND event_hour >= TIMESTAMP '2024-09-05 00:00:00' "
            "AND event_hour < TIMESTAMP '2024-09-08 00:00:00' GROUP BY page_title ORDER BY v DESC LIMIT 10"
        ),
    }

    slice_df = spark.table(args.layout_b_table).filter(
        f"event_hour >= TIMESTAMP '{args.start_date} 00:00:00' "
        f"AND event_hour <= TIMESTAMP '{args.end_date} 23:00:00'"
    )

    # Step 1 (Sequential): Benchmark Layout B write time & drop scratch table BEFORE creating Layout A
    layout_b_bench = "lakehouse.silver.exp2_layout_b_bench"
    safe_drop_table(spark, layout_b_bench)
    ensure_silver_table(spark, layout_b_bench, layout="daily_lang")
    t_b = time.perf_counter()
    slice_df.repartition(16, "event_date", "lang").sortWithinPartitions("lang", "page_title").writeTo(layout_b_bench).append()
    layout_b_write_sec = round(time.perf_counter() - t_b, 2)
    safe_drop_table(spark, layout_b_bench)

    layout_b_metrics = benchmark_table(
        spark,
        args.layout_b_table,
        f"partition.event_hour_day BETWEEN DATE '{args.start_date}' AND DATE '{args.end_date}'",
        queries,
    )

    # Step 2 (Sequential): Create Layout A (monthly, unsorted), benchmark, and immediately DROP
    safe_drop_table(spark, args.layout_a_table)
    ensure_silver_table(spark, args.layout_a_table, layout="monthly")
    t_a = time.perf_counter()
    slice_df.writeTo(args.layout_a_table).append()
    layout_a_write_sec = round(time.perf_counter() - t_a, 2)

    layout_a_metrics = benchmark_table(spark, args.layout_a_table, "1=1", queries)
    safe_drop_table(spark, args.layout_a_table)

    results = {
        "window": [args.start_date, args.end_date],
        "layout_a_write_sec": layout_a_write_sec,
        "layout_b_write_sec": layout_b_write_sec,
        "tables": {
            "layout_a_monthly_unsorted": layout_a_metrics,
            "layout_b_daily_lang_sorted": layout_b_metrics,
        },
    }

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))
    print(f"Dropped temporary table {args.layout_a_table}. Run `volume.vacuum` in SeaweedFS shell if needed.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
