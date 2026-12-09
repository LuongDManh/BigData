#!/usr/bin/env python3
"""Iceberg Table Maintenance Helper (Compaction & Snapshot Expiration) via Lakekeeper REST Catalog."""

from __future__ import annotations

import argparse

from src.processing.spark_session_factory import build_lakehouse_spark


def main() -> int:
    p = argparse.ArgumentParser(description="Run Iceberg rewrite_data_files & expire_snapshots.")
    p.add_argument("--table", default="silver.pageviews_hourly")
    p.add_argument("--retain-last", type=int, default=3)
    args = p.parse_args()

    spark = build_lakehouse_spark("Iceberg-Maintenance")
    spark.sql(f"CALL lakehouse.system.rewrite_data_files(table => '{args.table}')").show()
    spark.sql(
        f"CALL lakehouse.system.expire_snapshots(table => '{args.table}', retain_last => {args.retain_last})"
    ).show()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
