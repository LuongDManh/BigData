#!/usr/bin/env python3
"""
Exp 2: Storage / Partition Layout Comparison on Identical 14-Day Slice (v5).
- BOTH Layout A (months, unsorted) and Layout B (days+lang, locally sorted) are evaluated on the
  EXACT same 14-day slice (2024-09-01..2024-09-14) at identical `replication=010` in `s3://lakehouse`.
- Records write times for both layouts, exact 14-day `.files` stats, EXPLAIN FORMATTED pruning plans,
  and P50 + P95 query latencies, then drops temporary Layout A table cleanly.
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
    p = argparse.ArgumentParser(description="Exp 2: Fair 14-day Partition Layout Benchmark (same rep=010).")
    p.add_argument("--start-date", default="2024-09-01")
    p.add_argument("--end-date", default="2024-09-14")
    p.add_argument("--layout-b-table", default="lakehouse.silver.pageviews_hourly")
    p.add_argument("--layout-a-table", default="lakehouse.silver.exp2_layout_a_monthly")
    p.add_argument("--out-json", type=Path, default=Path("experiments/results/exp2_partition_layouts.json"))
    args = p.parse_args()

    spark = build_lakehouse_spark("Exp2-Partition-Layouts-14d")

    spark.sql(f"DROP TABLE IF EXISTS {args.layout_a_table} PURGE")
    ensure_silver_table(spark, args.layout_a_table, layout="monthly")

    slice_df = spark.table(args.layout_b_table).filter(
        f"event_date BETWEEN DATE '{args.start_date}' AND DATE '{args.end_date}'"
    )

    t0 = time.perf_counter()
    slice_df.writeTo(args.layout_a_table).append()
    layout_a_write_sec = round(time.perf_counter() - t0, 2)

    # Also measure Layout B 14-day write time into a temporary table, then drop immediately
    layout_b_bench = "lakehouse.silver.exp2_layout_b_bench"
    spark.sql(f"DROP TABLE IF EXISTS {layout_b_bench} PURGE")
    ensure_silver_table(spark, layout_b_bench, layout="daily_lang")
    t1 = time.perf_counter()
    slice_df.repartition(16, "event_date", "lang").sortWithinPartitions("lang", "page_title").writeTo(layout_b_bench).append()
    layout_b_write_sec = round(time.perf_counter() - t1, 2)
    spark.sql(f"DROP TABLE IF EXISTS {layout_b_bench} PURGE")

    results = {
        "window": [args.start_date, args.end_date],
        "layout_a_write_sec": layout_a_write_sec,
        "layout_b_write_sec": layout_b_write_sec,
        "tables": {},
    }

    queries = {
        "filter_single_day_vi": "SELECT count(*), sum(view_count) FROM {tbl} WHERE event_date = DATE '2024-09-07' AND lang = 'vi'",
        "filter_single_page_14d": "SELECT event_hour, sum(view_count) FROM {tbl} WHERE lang = 'vi' AND page_title = 'Bão_Yagi_(2024)' AND event_date BETWEEN DATE '2024-09-01' AND DATE '2024-09-14' GROUP BY event_hour",
        "filter_3day_en_top10": "SELECT page_title, sum(view_count) AS v FROM {tbl} WHERE lang = 'en' AND event_date BETWEEN DATE '2024-09-05' AND DATE '2024-09-07' GROUP BY page_title ORDER BY v DESC LIMIT 10",
    }

    for label, tbl, file_filter in [
        ("layout_a_monthly_unsorted", args.layout_a_table, "1=1"),
        (
            "layout_b_daily_lang_sorted",
            args.layout_b_table,
            f"partition.event_hour_day BETWEEN DATE '{args.start_date}' AND DATE '{args.end_date}'",
        ),
    ]:
        file_stats = spark.sql(
            f"SELECT count(*) AS num_files, round(avg(file_size_in_bytes)/1048576, 2) AS avg_mb, "
            f"round(sum(file_size_in_bytes)/1073741824, 3) AS total_gb FROM {tbl}.files WHERE {file_filter}"
        ).collect()[0].asDict()

        q_metrics = {}
        for q_name, q_tpl in queries.items():
            sql_q = q_tpl.format(tbl=tbl)
            explain_plan = spark.sql(f"EXPLAIN FORMATTED {sql_q}").collect()[0][0][:1200]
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

        results["tables"][label] = {"file_stats_14d": file_stats, "queries": q_metrics}

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))

    spark.sql(f"DROP TABLE IF EXISTS {args.layout_a_table} PURGE")
    print(f"Dropped temporary table {args.layout_a_table}. Run `volume.vacuum` in SeaweedFS shell to reclaim space.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
