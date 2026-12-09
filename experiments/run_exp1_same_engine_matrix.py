#!/usr/bin/env python3
"""
Exp 1: Raw Detailed Queries vs Preaggregated Serving — Same-Engine Controlled Matrix (v5).
Separates Preaggregation speedup from Engine-difference speedup by measuring BOTH pairs:
  - Pair A (Spark SQL): Raw `lakehouse.silver.pageviews_hourly` vs Preaggregated `lakehouse.gold.*`
  - Pair B (ClickHouse): Raw `icebergS3()` (via Lakekeeper metadata URI) vs Preaggregated `serving.*`
Runs 1 warmup + 5 timed iterations per query and exports Median (P50) & P95 latencies to CSV.
"""

from __future__ import annotations

import argparse
import csv
import os
import statistics
import time
from pathlib import Path
from typing import Callable, List, Tuple

import clickhouse_connect
import requests

from src.processing.spark_session_factory import build_lakehouse_spark


def time_query(fn: Callable[[], int], runs: int = 5) -> Tuple[float, float, int]:
    fn()  # warmup
    latencies_ms: List[float] = []
    rows = 0
    for _ in range(runs):
        t0 = time.perf_counter()
        rows = fn()
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    latencies_ms.sort()
    p50 = statistics.median(latencies_ms)
    p95 = latencies_ms[min(len(latencies_ms) - 1, int(0.95 * len(latencies_ms)))]
    return round(p50, 2), round(p95, 2), rows


def fetch_iceberg_table_location() -> str:
    """Queries Lakekeeper REST Catalog for active table location (ClickHouse icebergS3 fallback)."""
    base = os.getenv("LAKEKEEPER_URI", "http://lakekeeper.bdsp.svc.cluster.local:8181/catalog")
    warehouse = os.getenv("LAKEKEEPER_WAREHOUSE", "lakehouse")
    url = f"{base}/v1/{warehouse}/namespaces/silver/tables/pageviews_hourly"
    try:
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        loc = resp.json().get("metadata", {}).get("location")
        if loc:
            return loc.replace("s3://", f"{os.getenv('S3_ENDPOINT', 'http://seaweedfs-s3.bdsp.svc.cluster.local:8333')}/")
    except Exception:
        pass
    return f"{os.getenv('S3_ENDPOINT', 'http://seaweedfs-s3.bdsp.svc.cluster.local:8333')}/lakehouse/silver/pageviews_hourly/"


def main() -> int:
    p = argparse.ArgumentParser(description="Exp 1: Same-engine Raw vs Preaggregated benchmark.")
    p.add_argument("--start-date", default="2024-09-01")
    p.add_argument("--end-date", default="2024-09-07")
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--out-csv", type=Path, default=Path("experiments/results/exp1_same_engine_matrix.csv"))
    args = p.parse_args()

    spark = build_lakehouse_spark("Exp1-Same-Engine-Matrix")
    ch = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "bdsp_admin"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )
    s3_key = os.getenv("S3_ACCESS_KEY", "")
    s3_sec = os.getenv("S3_SECRET_KEY", "")
    iceberg_url = fetch_iceberg_table_location()

    benchmarks = [
        (
            "Q1_DailyProjectTraffic",
            "spark",
            "raw_silver",
            lambda: len(
                spark.sql(
                    f"SELECT event_date, lang, sum(view_count) FROM lakehouse.silver.pageviews_hourly "
                    f"WHERE event_date BETWEEN '{args.start_date}' AND '{args.end_date}' GROUP BY event_date, lang"
                ).collect()
            ),
        ),
        (
            "Q1_DailyProjectTraffic",
            "spark",
            "preagg_gold",
            lambda: len(
                spark.sql(
                    f"SELECT event_date, lang, sum(total_views) FROM lakehouse.gold.project_traffic_hourly "
                    f"WHERE event_date BETWEEN '{args.start_date}' AND '{args.end_date}' GROUP BY event_date, lang"
                ).collect()
            ),
        ),
        (
            "Q1_DailyProjectTraffic",
            "clickhouse",
            "raw_icebergS3",
            lambda: len(
                ch.query(
                    f"SELECT event_date, lang, sum(view_count) FROM icebergS3('{iceberg_url}', '{s3_key}', '{s3_sec}') "
                    f"WHERE event_date BETWEEN '{args.start_date}' AND '{args.end_date}' GROUP BY event_date, lang"
                ).result_rows
            ),
        ),
        (
            "Q1_DailyProjectTraffic",
            "clickhouse",
            "preagg_serving",
            lambda: len(
                ch.query(
                    f"SELECT toDate(event_hour) AS d, lang, sum(total_views) FROM serving.v_unified_project_traffic_hourly "
                    f"WHERE event_hour >= '{args.start_date} 00:00:00' AND event_hour <= '{args.end_date} 23:00:00' GROUP BY d, lang"
                ).result_rows
            ),
        ),
        (
            "Q2_Top20ViPages",
            "clickhouse",
            "raw_icebergS3",
            lambda: len(
                ch.query(
                    f"SELECT page_title, sum(view_count) AS v FROM icebergS3('{iceberg_url}', '{s3_key}', '{s3_sec}') "
                    f"WHERE lang='vi' AND is_system_page=false AND event_date BETWEEN '{args.start_date}' AND '{args.end_date}' "
                    f"GROUP BY page_title ORDER BY v DESC LIMIT 20"
                ).result_rows
            ),
        ),
        (
            "Q2_Top20ViPages",
            "clickhouse",
            "preagg_serving_mv",
            lambda: len(
                ch.query(
                    f"SELECT page_title, sum(total_views) AS v FROM serving.batch_daily_page_rollup "
                    f"WHERE lang='vi' AND event_date BETWEEN '{args.start_date}' AND '{args.end_date}' "
                    f"GROUP BY page_title ORDER BY v DESC LIMIT 20"
                ).result_rows
            ),
        ),
    ]

    args.out_csv.parent.mkdir(parents=True, exist_ok=True)
    with args.out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["query", "engine", "layer", "p50_ms", "p95_ms", "rows_returned"])
        writer.writeheader()
        for q_name, engine, layer, fn in benchmarks:
            p50, p95, rows = time_query(fn, runs=args.runs)
            rec = {"query": q_name, "engine": engine, "layer": layer, "p50_ms": p50, "p95_ms": p95, "rows_returned": rows}
            writer.writerow(rec)
            print(rec)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
