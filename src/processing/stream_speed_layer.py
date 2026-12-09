#!/usr/bin/env python3
"""
Spark Structured Streaming Speed Layer (aligned with implementation_plan.md v5).
Runs inside K8s Deployment `spark-streaming-driver` (`restartPolicy: Always`) for Exp 5B.
Key guarantees:
  1. Uses shared `common_transforms` (100% native JVM SQL, zero Python UDFs)
  2. Event-time Watermark = 2 hours on `event_hour` (supports Stretch Exp 6 Late Data)
  3. Zero look-ahead: joins ONLY against `lakehouse.gold.hourly_page_baselines_pre_T` (< cutoff_T)
     with Cold-Start fallback (`coalesce(mu, 0.0)`) and automatic broadcast vs pre-partitioned cache
  4. Monotonic `version_ts = (run_epoch_sec << 20) + batch_id` (immune to checkpoint reset!)
  5. Idempotent TWO-BRANCH direct write to ClickHouse `ReplacingMergeTree(version_ts)`:
       - Branch 1: `serving.speed_project_traffic_hourly` (100% unfiltered views, ~4 rows/hour)
       - Branch 2: `serving.speed_pageviews_filtered`     (deterministic SinkPredicate V >= V_sink)
     Eliminates SummingMergeTree MV double-counting on retries/driver crashes!
"""

from __future__ import annotations

import logging
import os
import time

from pyspark.sql import DataFrame, functions as F

from src.processing.common_transforms import (
    apply_sink_filter,
    compute_diurnal_z_score,
    normalize_parsed_pageviews,
    pivot_page_hourly_views,
)
from src.processing.spark_session_factory import build_lakehouse_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("stream_speed_layer")

RUN_EPOCH_SEC = int(time.time())
BROADCAST_ROW_LIMIT = 4_000_000  # ~350 MB JVM deserialized guard; above this uses pre-partitioned cache


def clickhouse_jdbc_props() -> tuple[str, dict[str, str]]:
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    url = f"jdbc:clickhouse://{host}:{port}/serving"
    props = {
        "user": os.getenv("CLICKHOUSE_USER", "bdsp_admin"),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
        "driver": "com.clickhouse.jdbc.ClickHouseDriver",
        "batchsize": "50000",
    }
    return url, props


def make_version_ts(batch_id: int) -> int:
    """Monotonic UInt64 version immune to batch_id=0 reset if checkpoint is recreated."""
    return (RUN_EPOCH_SEC << 20) + int(batch_id)


def main() -> int:
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.bdsp.svc.cluster.local:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "wikimedia.pageviews.raw")
    checkpoint_loc = os.getenv("CHECKPOINT_LOCATION", "s3a://lakehouse/checkpoints/speed_pageviews/")
    trigger_interval = os.getenv("STREAM_TRIGGER_INTERVAL", "10 seconds")

    spark = build_lakehouse_spark("Wikipedia-Speed-Layer-Streaming")

    # Load strictly pre-T baseline (< cutoff_T) and pick safe join strategy
    baselines_df = spark.table("lakehouse.gold.hourly_page_baselines_pre_T").select(
        "lang", "page_title", "hour_of_day", "mu_14d", "sigma_14d"
    )
    baseline_rows = baselines_df.count()
    use_broadcast = baseline_rows <= BROADCAST_ROW_LIMIT
    if use_broadcast:
        logger.info("Baseline rows=%d <= %d -> using broadcast() join.", baseline_rows, BROADCAST_ROW_LIMIT)
        baselines_ready = F.broadcast(baselines_df.cache())
    else:
        logger.info("Baseline rows=%d > %d -> using 8-partition cached Hash Join.", baseline_rows, BROADCAST_ROW_LIMIT)
        baselines_ready = baselines_df.repartition(8, "lang", "page_title").cache()

    jdbc_url, jdbc_props = clickhouse_jdbc_props()

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse compact TSV payload: event_hour\tdomain_code\tpage_title\tview_count
    tsv_cols = F.split(F.col("value").cast("string"), "\t")
    parsed = raw_kafka.select(
        F.to_timestamp(tsv_cols.getItem(0), "yyyy-MM-dd HH:mm:ss").alias("event_hour"),
        tsv_cols.getItem(1).alias("domain_code"),
        tsv_cols.getItem(2).alias("raw_title"),
        tsv_cols.getItem(3).cast("int").alias("view_count"),
    ).filter(F.col("event_hour").isNotNull())

    # Apply event-time Watermark (2 hours) and shared native normalization + deduplication
    watermarked = parsed.withWatermark("event_hour", "2 hours")
    normalized_stream = normalize_parsed_pageviews(watermarked)

    def write_two_branch_idempotent(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        v_ts = make_version_ts(batch_id)
        cached = batch_df.cache()
        try:
            # BRANCH 1 (Tier-1 Exact Reconciliation): 100% unfiltered project traffic (~4 rows/hour)
            proj_df = (
                cached.groupBy("event_hour", "lang", "access_type")
                .agg(
                    F.sum("view_count").cast("bigint").alias("total_views"),
                    F.count("*").cast("bigint").alias("active_pages"),
                )
                .withColumn("version_ts", F.lit(v_ts).cast("bigint"))
            )
            proj_df.write.jdbc(jdbc_url, "serving.speed_project_traffic_hourly", mode="append", properties=jdbc_props)

            # BRANCH 2 (Tier-2 Serving): Deterministic SinkPredicate + Cold-Start Z_stream
            pivoted = pivot_page_hourly_views(cached)
            filtered = apply_sink_filter(pivoted).withColumn("hour_of_day", F.hour("event_hour"))
            scored = (
                filtered.join(baselines_ready, on=["lang", "page_title", "hour_of_day"], how="left")
                .select(
                    "event_hour",
                    "lang",
                    "page_title",
                    "desktop_views",
                    "mobile_views",
                    "total_views",
                    compute_diurnal_z_score(F.col("total_views"), F.col("mu_14d"), F.col("sigma_14d")).alias("z_stream"),
                    F.lit(v_ts).cast("bigint").alias("version_ts"),
                )
            )
            scored.write.jdbc(jdbc_url, "serving.speed_pageviews_filtered", mode="append", properties=jdbc_props)
            logger.info("Batch %d committed (version_ts=%d) to ClickHouse 2-branch ReplacingMergeTree.", batch_id, v_ts)
        finally:
            cached.unpersist()

    query = (
        normalized_stream.writeStream.outputMode("update")
        .trigger(processingTime=trigger_interval)
        .option("checkpointLocation", checkpoint_loc)
        .foreachBatch(write_two_branch_idempotent)
        .start()
    )
    logger.info("Streaming query started (run_epoch=%d, checkpoint=%s).", RUN_EPOCH_SEC, checkpoint_loc)
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
