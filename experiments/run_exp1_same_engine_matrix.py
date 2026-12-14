#!/usr/bin/env python3
"""
Exp 1: Raw Detailed Queries vs Preaggregated Serving — Same-Engine Controlled Matrix (v5).
Runs ALL 5 representative analytical queries on BOTH pairs:
  - Pair A (Spark SQL): Raw `lakehouse.silver.pageviews_hourly` vs Preaggregated `lakehouse.gold.*`
  - Pair B (ClickHouse): Raw `icebergS3()` vs Preaggregated `serving.*` (MergeTree + Batch MV)
1 warmup + 5 timed runs per query -> P50 / P95 CSV.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import statistics
import time
from pathlib import Path
from typing import Callable, List, Tuple

import clickhouse_connect
import requests

from src.processing.spark_session_factory import build_lakehouse_spark


def time_query(fn: Callable[[], Tuple[int, int, int]], runs: int = 5) -> Tuple[float, float, int, int, int]:
    fn()  # warmup
    latencies_ms: List[float] = []
    rows, read_rows, read_bytes = 0, 0, 0
    for _ in range(runs):
        t0 = time.perf_counter()
        rows, read_rows, read_bytes = fn()
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    latencies_ms.sort()
    p50 = statistics.median(latencies_ms)
    p95 = latencies_ms[min(len(latencies_ms) - 1, int(0.95 * len(latencies_ms)))]
    return round(p50, 2), round(p95, 2), rows, read_rows, read_bytes


def fetch_iceberg_table_location() -> str:
    base = os.getenv("LAKEKEEPER_URI", "http://lakekeeper.bdsp.svc.cluster.local:8181/catalog")
    warehouse = os.getenv("LAKEKEEPER_WAREHOUSE", "lakehouse")
    s3_ep = os.getenv("S3_ENDPOINT", "http://seaweedfs-s3.bdsp.svc.cluster.local:8333").rstrip("/")
    prefix = warehouse
    try:
        cfg = requests.get(f"{base}/v1/config", params={"warehouse": warehouse}, timeout=10)
        cfg.raise_for_status()
        prefix = (cfg.json().get("defaults") or {}).get("prefix") or warehouse
        resp = requests.get(f"{base}/v1/{prefix}/namespaces/silver/tables/pageviews_hourly", timeout=10)
        resp.raise_for_status()
        loc = resp.json().get("metadata", {}).get("location")
        if loc:
            return loc.replace("s3://", f"{s3_ep}/").rstrip("/") + "/"
    except Exception:
        pass
    return f"{s3_ep}/lakehouse/silver/pageviews_hourly/"


def main() -> int:
    p = argparse.ArgumentParser(description="Exp 1: 5-Query Same-Engine Raw vs Preaggregated Matrix.")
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
    s_dt, e_dt = args.start_date, args.end_date
    d0 = dt.date.fromisoformat(s_dt)
    d1 = dt.date.fromisoformat(e_dt)
    date_glob = ",".join((d0 + dt.timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1))
    table_loc = fetch_iceberg_table_location()
    # ClickHouse 24.8 iceberg() cannot decode gzip-compressed .gz.metadata.json written by Lakekeeper v0.15;
    # read the exact same Silver Iceberg Parquet partition files directly over S3 with partition-glob pruning.
    ice = f"s3('{table_loc}data/event_hour_day={{{date_glob}}}/lang=*/*.parquet', '{s3_key}', '{s3_sec}', 'Parquet')"
    ice_end_day = f"s3('{table_loc}data/event_hour_day={e_dt}/lang=en/*.parquet', '{s3_key}', '{s3_sec}', 'Parquet')"

    def spark_q(sql: str):
        def _run() -> Tuple[int, int, int]:
            res = spark.sql(sql).collect()
            return len(res), -1, -1
        return _run

    def ch_q(sql: str):
        def _run() -> Tuple[int, int, int]:
            res = ch.query(sql)
            s = res.summary or {}
            return len(res.result_rows), int(s.get("read_rows", 0)), int(s.get("read_bytes", 0))
        return _run

    benchmarks = [
        # Q1: Daily Project Traffic by Language
        ("Q1_DailyProjectTraffic", "spark", "raw_silver", spark_q(f"SELECT event_date, lang, sum(view_count) FROM lakehouse.silver.pageviews_hourly WHERE event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY event_date, lang")),
        ("Q1_DailyProjectTraffic", "spark", "preagg_gold", spark_q(f"SELECT event_date, lang, sum(total_views) FROM lakehouse.gold.project_traffic_hourly WHERE event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY event_date, lang")),
        ("Q1_DailyProjectTraffic", "clickhouse", "raw_icebergS3", ch_q(f"SELECT event_date, lang, sum(view_count) FROM {ice} WHERE event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY event_date, lang")),
        ("Q1_DailyProjectTraffic", "clickhouse", "preagg_serving", ch_q(f"SELECT toDate(event_hour) AS d, lang, sum(total_views) FROM serving.v_unified_project_traffic_hourly WHERE event_hour BETWEEN '{s_dt} 00:00:00' AND '{e_dt} 23:00:00' GROUP BY d, lang")),
        # Q2: Top 20 Vietnamese Content Pages
        ("Q2_Top20ViPages", "spark", "raw_silver", spark_q(f"SELECT page_title, sum(view_count) AS v FROM lakehouse.silver.pageviews_hourly WHERE lang='vi' AND is_system_page=false AND event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY page_title ORDER BY v DESC LIMIT 20")),
        ("Q2_Top20ViPages", "spark", "preagg_gold", spark_q(f"SELECT page_title, sum(day_views) AS v FROM lakehouse.gold.page_daily_attention WHERE lang='vi' AND event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY page_title ORDER BY v DESC LIMIT 20")),
        ("Q2_Top20ViPages", "clickhouse", "raw_icebergS3", ch_q(f"SELECT page_title, sum(view_count) AS v FROM {ice} WHERE lang='vi' AND is_system_page=false AND event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY page_title ORDER BY v DESC LIMIT 20")),
        ("Q2_Top20ViPages", "clickhouse", "preagg_serving_mv", ch_q(f"SELECT page_title, sum(total_views) AS v FROM serving.batch_daily_page_rollup WHERE lang='vi' AND event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY page_title ORDER BY v DESC LIMIT 20")),
        # Q3: 24-Hour Diurnal Total Traffic by Access Type (semantically identical across all 4 branches!)
        ("Q3_DiurnalMobileShare", "spark", "raw_silver", spark_q(f"SELECT lang, hour(event_hour) AS h, access_type, sum(view_count) FROM lakehouse.silver.pageviews_hourly WHERE event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY lang, h, access_type")),
        ("Q3_DiurnalMobileShare", "spark", "preagg_gold", spark_q(f"SELECT lang, hour(event_hour) AS h, access_type, sum(total_views) FROM lakehouse.gold.project_traffic_hourly WHERE event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY lang, h, access_type")),
        ("Q3_DiurnalMobileShare", "clickhouse", "raw_icebergS3", ch_q(f"SELECT lang, toHour(event_hour) AS h, access_type, sum(view_count) FROM {ice} WHERE event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY lang, h, access_type")),
        ("Q3_DiurnalMobileShare", "clickhouse", "preagg_serving", ch_q(f"SELECT lang, toHour(event_hour) AS h, access_type, sum(total_views) FROM serving.v_unified_project_traffic_hourly WHERE event_hour BETWEEN '{s_dt} 00:00:00' AND '{e_dt} 23:00:00' GROUP BY lang, h, access_type")),
        # Q4: Single-Page Hourly Trajectory (Typhoon Yagi)
        ("Q4_YagiHourlyTrajectory", "spark", "raw_silver", spark_q(f"SELECT event_hour, sum(view_count) FROM lakehouse.silver.pageviews_hourly WHERE lang='vi' AND page_title='Bão_Yagi_(2024)' AND event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY event_hour ORDER BY event_hour")),
        ("Q4_YagiHourlyTrajectory", "spark", "preagg_gold", spark_q(f"SELECT event_hour, total_views FROM lakehouse.gold.page_hourly_attention WHERE lang='vi' AND page_title='Bão_Yagi_(2024)' AND event_date BETWEEN '{s_dt}' AND '{e_dt}' ORDER BY event_hour")),
        ("Q4_YagiHourlyTrajectory", "clickhouse", "raw_icebergS3", ch_q(f"SELECT event_hour, sum(view_count) FROM {ice} WHERE lang='vi' AND page_title='Bão_Yagi_(2024)' AND event_date BETWEEN '{s_dt}' AND '{e_dt}' GROUP BY event_hour ORDER BY event_hour")),
        ("Q4_YagiHourlyTrajectory", "clickhouse", "preagg_serving", ch_q(f"SELECT event_hour, total_views FROM serving.v_unified_pageviews_filtered WHERE lang='vi' AND page_title='Bão_Yagi_(2024)' AND event_hour BETWEEN '{s_dt} 00:00:00' AND '{e_dt} 23:00:00' ORDER BY event_hour")),
        # Q5: Top 50 High-Volume Content Pages on Peak Day (semantically identical across all 4 branches!)
        ("Q5_PeakDayTop50En", "spark", "raw_silver", spark_q(f"SELECT page_title, sum(view_count) AS v FROM lakehouse.silver.pageviews_hourly WHERE lang='en' AND is_system_page=false AND event_date='{e_dt}' GROUP BY page_title HAVING v >= 5000 ORDER BY v DESC LIMIT 50")),
        ("Q5_PeakDayTop50En", "spark", "preagg_gold", spark_q(f"SELECT page_title, day_views AS v FROM lakehouse.gold.page_daily_attention WHERE lang='en' AND event_date='{e_dt}' AND day_views >= 5000 ORDER BY v DESC LIMIT 50")),
        ("Q5_PeakDayTop50En", "clickhouse", "raw_icebergS3", ch_q(f"SELECT page_title, sum(view_count) AS v FROM {ice_end_day} WHERE lang='en' AND is_system_page=false AND event_date='{e_dt}' GROUP BY page_title HAVING v >= 5000 ORDER BY v DESC LIMIT 50")),
        ("Q5_PeakDayTop50En", "clickhouse", "preagg_serving", ch_q(f"SELECT page_title, sum(total_views) AS v FROM serving.v_unified_pageviews_filtered WHERE lang='en' AND event_hour BETWEEN '{e_dt} 00:00:00' AND '{e_dt} 23:00:00' GROUP BY page_title HAVING v >= 5000 ORDER BY v DESC LIMIT 50")),
    ]

    raw_p50_map: dict[tuple[str, str], float] = {}
    args.out_csv.parent.mkdir(parents=True, exist_ok=True)
    with args.out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["query", "engine", "layer", "p50_ms", "p95_ms", "speedup_vs_raw", "read_rows", "read_bytes", "rows_returned"],
        )
        writer.writeheader()
        for q_name, engine, layer, fn in benchmarks:
            p50, p95, rows, r_rows, r_bytes = time_query(fn, runs=args.runs)
            if layer.startswith("raw_"):
                raw_p50_map[(q_name, engine)] = p50
                speedup = 1.0
            else:
                base = raw_p50_map.get((q_name, engine), p50)
                speedup = round(base / p50, 2) if p50 > 0 else 0.0
            rec = {
                "query": q_name,
                "engine": engine,
                "layer": layer,
                "p50_ms": p50,
                "p95_ms": p95,
                "speedup_vs_raw": speedup,
                "read_rows": r_rows,
                "read_bytes": r_bytes,
                "rows_returned": rows,
            }
            writer.writerow(rec)
            print(rec)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
