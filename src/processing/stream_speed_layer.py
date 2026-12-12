#!/usr/bin/env python3
"""
Spark Structured Streaming Speed Layer (aligned with implementation_plan.md v5).
Runs inside K8s Deployment `spark-streaming-driver` (`restartPolicy: Always`) for Exp 5B.

Architecture of 2 Independent Stateful Queries (guarantees exact cumulative totals in update mode):
  - Query 1 (Tier-1 Exact Reconciliation, 100% unfiltered traffic):
      Aggregates stateful stream directly by `(event_hour, lang, access_type)` with 2h watermark
      so every `outputMode("update")` micro-batch emits the COMPLETE cumulative total for that key
      into `serving.speed_project_traffic_hourly` (`ReplacingMergeTree(version_ts)`).
  - Query 2 (Tier-2 Serving, deterministic SinkPredicate `V >= V_sink`):
      Aggregates & pivots stateful stream directly by `(event_hour, lang, page_title, is_system_page)`
      computing cumulative `(desktop_views, mobile_views, total_views)` in Spark's state store,
      applies `apply_sink_filter`, left-joins pre-T baseline (`< cutoff_T`, Cold-Start safe),
      and writes into `serving.speed_pageviews_filtered` (`ReplacingMergeTree(version_ts)`).
"""

from __future__ import annotations

import logging
import os
import time

from pyspark.sql import DataFrame, functions as F

from src.processing.common_transforms import (
    apply_sink_filter,
    clean_parsed_pageviews,
    compute_diurnal_z_score,
)
from src.processing.constants import make_version_ts as _make_version_ts
from src.processing.spark_session_factory import build_lakehouse_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("stream_speed_layer")

RUN_EPOCH_SEC = int(time.time())
BROADCAST_ROW_LIMIT = 1_000_000


def clickhouse_jdbc_props() -> tuple[str, dict[str, str]]:
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    url = f"jdbc:clickhouse://{host}:{port}/serving?use_time_zone=UTC&use_server_time_zone=true"
    props = {
        "user": os.getenv("CLICKHOUSE_USER", "bdsp_admin"),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
        "driver": "com.clickhouse.jdbc.ClickHouseDriver",
        "batchsize": "50000",
        "typeMappings": "UInt64=java.lang.Long,UInt32=java.lang.Integer",
    }
    return url, props


def make_version_ts(batch_id: int) -> int:
    """Monotonic UInt64 version immune to batch_id=0 reset if checkpoint is recreated."""
    return _make_version_ts(RUN_EPOCH_SEC, batch_id)


def parse_and_clean_kafka_stream(raw_kafka: DataFrame) -> DataFrame:
    """Parses compact TSV from Kafka and delegates directly to shared `common_transforms.clean_parsed_pageviews`."""
    tsv_cols = F.split(F.col("value").cast("string"), "\t")
    parsed = raw_kafka.select(
        F.to_timestamp(tsv_cols.getItem(0), "yyyy-MM-dd HH:mm:ss").alias("event_hour"),
        tsv_cols.getItem(1).alias("domain_code"),
        tsv_cols.getItem(2).alias("raw_title"),
        tsv_cols.getItem(3).cast("int").alias("view_count"),
    ).filter(F.col("event_hour").isNotNull())
    return clean_parsed_pageviews(parsed).withWatermark("event_hour", "2 hours")


def main() -> int:
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.bdsp.svc.cluster.local:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "wikimedia.pageviews.raw")
    checkpoint_base = os.getenv("CHECKPOINT_LOCATION", "s3a://lakehouse/checkpoints/speed_pageviews").rstrip("/")
    trigger_interval = os.getenv("STREAM_TRIGGER_INTERVAL", "10 seconds")

    spark = build_lakehouse_spark("Wikipedia-Speed-Layer-Streaming")

    # Load strictly pre-T baseline (< cutoff_T) and choose safe join strategy
    baselines_df = spark.table("lakehouse.gold.hourly_page_baselines_pre_T").select(
        "lang", "page_title", "hour_of_day", "mu_14d", "sigma_14d"
    )
    baseline_rows = baselines_df.count()
    if baseline_rows <= BROADCAST_ROW_LIMIT:
        logger.info("Baseline rows=%d <= %d -> using broadcast() join.", baseline_rows, BROADCAST_ROW_LIMIT)
        baselines_ready = F.broadcast(baselines_df.cache())
    else:
        logger.info("Baseline rows=%d > %d -> using 16-partition cached Hash Join.", baseline_rows, BROADCAST_ROW_LIMIT)
        baselines_ready = baselines_df.repartition(16, "lang", "page_title").cache()

    jdbc_url, jdbc_props = clickhouse_jdbc_props()

    def make_kafka_source() -> DataFrame:
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("subscribe", kafka_topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )

    # -------------------------------------------------------------------------
    # QUERY 1 (Tier-1 Exact Reconciliation): Stateful cumulative sum by (event_hour, lang, access_type)
    # -------------------------------------------------------------------------
    stream_t1 = parse_and_clean_kafka_stream(make_kafka_source()).groupBy(
        "event_hour", "lang", "access_type"
    ).agg(
        F.sum(F.col("view_count").cast("bigint")).alias("total_views"),
        F.approx_count_distinct("page_title").cast("bigint").alias("active_pages"),
    )

    def write_branch1_project_traffic(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        v_ts = make_version_ts(batch_id)
        out = batch_df.withColumn("version_ts", F.lit(v_ts).cast("bigint"))
        out.write.jdbc(jdbc_url, "serving.speed_project_traffic_hourly", mode="append", properties=jdbc_props)
        logger.info("[Q1-ProjectTraffic] Batch %d committed (version_ts=%d).", batch_id, v_ts)

    q1 = (
        stream_t1.writeStream.queryName("speed_project_traffic")
        .outputMode("update")
        .trigger(processingTime=trigger_interval)
        .option("checkpointLocation", f"{checkpoint_base}/project_traffic")
        .foreachBatch(write_branch1_project_traffic)
        .start()
    )

    # -------------------------------------------------------------------------
    # QUERY 2 (Tier-2 Serving): Stateful cumulative pivot by (event_hour, lang, page_title, is_system_page)
    # Ensures desktop & mobile updates arriving in different micro-batches never overwrite each other!
    # -------------------------------------------------------------------------
    stream_t2 = parse_and_clean_kafka_stream(make_kafka_source()).groupBy(
        "event_hour", "lang", "page_title", "is_system_page"
    ).agg(
        F.sum(F.when(F.col("access_type") == "desktop", F.col("view_count")).otherwise(0))
        .cast("bigint")
        .alias("desktop_views"),
        F.sum(F.when(F.col("access_type") == "mobile", F.col("view_count")).otherwise(0))
        .cast("bigint")
        .alias("mobile_views"),
        F.sum(F.col("view_count")).cast("bigint").alias("total_views"),
    )

    def write_branch2_filtered_pages(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        v_ts = make_version_ts(batch_id)
        filtered = apply_sink_filter(batch_df).withColumn("hour_of_day", F.hour("event_hour"))
        if filtered.isEmpty():
            return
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
        logger.info("[Q2-FilteredPages] Batch %d committed (version_ts=%d).", batch_id, v_ts)

    q2 = (
        stream_t2.writeStream.queryName("speed_pageviews_filtered")
        .outputMode("update")
        .trigger(processingTime=trigger_interval)
        .option("checkpointLocation", f"{checkpoint_base}/pageviews_filtered")
        .foreachBatch(write_branch2_filtered_pages)
        .start()
    )

    logger.info("Started 2 stateful streaming queries (run_epoch=%d, checkpoint_base=%s).", RUN_EPOCH_SEC, checkpoint_base)
    spark.streams.awaitAnyTermination()
    q1.stop()
    q2.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
