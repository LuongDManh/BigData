#!/usr/bin/env python3
"""
End-to-End Two-Level Ground-Truth Reconciliation Verifier (aligned with v5).
Asserts diff == 0 strictly over [start, end] (e.g., 2024-09-06 00:00:00 .. 2024-09-07 23:00:00):
  - Tier 1 (100% unfiltered views):
      SUM(serving.v_unified_project_traffic_hourly) == SUM(lakehouse.silver.pageviews_hourly)
  - Tier 2 (Deterministic SinkPredicate: !is_system_page AND total_views >= V_sink):
      SUM(serving.v_unified_pageviews_filtered) == SUM(filtered Silver Ground Truth)
Run after Exp 5A/5B or W7 MVP to prove 0 lost windows and 0 duplicate views!
"""

from __future__ import annotations

import argparse
import os
import sys

import clickhouse_connect
from pyspark.sql import functions as F

from src.processing.common_transforms import apply_sink_filter, pivot_page_hourly_views
from src.processing.spark_session_factory import build_lakehouse_spark


def main() -> int:
    p = argparse.ArgumentParser(description="Verify two-level exact reconciliation across Batch (<T) and Stream (>=T).")
    p.add_argument("--start", required=True, help="Window start UTC 'YYYY-MM-DD HH:MM:SS'")
    p.add_argument("--end", required=True, help="Window end UTC 'YYYY-MM-DD HH:MM:SS'")
    p.add_argument("--silver-table", default="lakehouse.silver.pageviews_hourly")
    args = p.parse_args()

    spark = build_lakehouse_spark("Verify-Two-Level-Reconciliation")
    ch = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "bdsp_admin"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )

    silver_slice = spark.table(args.silver_table).filter(
        (F.col("event_hour") >= F.to_timestamp(F.lit(args.start)))
        & (F.col("event_hour") <= F.to_timestamp(F.lit(args.end)))
    )

    # Tier 1 Ground Truth (100% unfiltered)
    gt_t1 = {
        r["lang"]: int(r["v"])
        for r in silver_slice.groupBy("lang").agg(F.sum("view_count").alias("v")).collect()
    }
    ch_t1 = {
        row[0]: int(row[1])
        for row in ch.query(
            f"SELECT lang, sum(total_views) FROM serving.v_unified_project_traffic_hourly "
            f"WHERE event_hour >= '{args.start}' AND event_hour <= '{args.end}' GROUP BY lang"
        ).result_rows
    }

    # Tier 2 Ground Truth (exact SinkPredicate)
    gt_t2_df = apply_sink_filter(pivot_page_hourly_views(silver_slice))
    gt_t2 = {
        r["lang"]: int(r["v"])
        for r in gt_t2_df.groupBy("lang").agg(F.sum("total_views").alias("v")).collect()
    }
    ch_t2 = {
        row[0]: int(row[1])
        for row in ch.query(
            f"SELECT lang, sum(total_views) FROM serving.v_unified_pageviews_filtered "
            f"WHERE event_hour >= '{args.start}' AND event_hour <= '{args.end}' GROUP BY lang"
        ).result_rows
    }

    spark.stop()

    ok = True
    for tier_name, gt, ch_map in [("Tier-1 (100% Project Views)", gt_t1, ch_t1), ("Tier-2 (SinkPredicate Filtered)", gt_t2, ch_t2)]:
        for lang in ("en", "vi"):
            g_val = gt.get(lang, 0)
            c_val = ch_map.get(lang, 0)
            diff = c_val - g_val
            status = "PASS" if diff == 0 else "FAIL"
            print(f"[{status}] {tier_name} | lang={lang} | ground_truth={g_val} | unified_clickhouse={c_val} | diff={diff}")
            if diff != 0:
                ok = False

    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
