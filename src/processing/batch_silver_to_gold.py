#!/usr/bin/env python3
"""
Batch Silver -> Gold Analytics & ClickHouse Batch Serving Export (aligned with v5).
Produces:
  1. lakehouse.gold.project_traffic_hourly        (100% Silver rows, unfiltered)
  2. lakehouse.gold.longtail_distribution         (2-stage monthly->global Zipf/CCDF/Gini)
  3. lakehouse.gold.hourly_page_baselines_pre_T   (STRICTLY < cutoff_T, no look-ahead!)
  4. lakehouse.gold.page_hourly_attention         (Z_diurnal, R, is_suspected_scraper on Candidate Pages)
  5. lakehouse.gold.page_daily_attention          (Z_daily for Sustained Attention)
  6. lakehouse.gold.page_attention_profiles       (short_lived / sustained / recurring via dense ACF >= 48h)
  7. [Optional --enable-langlinks] lakehouse.gold.multilingual_correlations (en <-> vi lag r(delta_tau))
Exports finalized (< cutoff_T) rows to ClickHouse `serving.batch_project_traffic_hourly`
and `serving.batch_pageviews_filtered` (applying deterministic SinkPredicate), then advances cutoff_T.
"""

from __future__ import annotations

import argparse
import logging
import os

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.processing.common_transforms import (
    D_MIN_EN,
    D_MIN_VI,
    V_MIN_EN,
    V_MIN_VI,
    apply_sink_filter,
    compute_daily_z_score,
    compute_diurnal_z_score,
    compute_growth_ratio,
    pivot_page_hourly_views,
)
from src.processing.spark_session_factory import build_lakehouse_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("batch_silver_to_gold")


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


def build_project_traffic_hourly(silver_df: DataFrame) -> DataFrame:
    return silver_df.groupBy("event_hour", "event_date", "lang", "access_type").agg(
        F.sum("view_count").cast("bigint").alias("total_views"),
        F.count("*").cast("bigint").alias("active_pages"),
    )


def build_longtail_two_stage(silver_df: DataFrame) -> DataFrame:
    """Two-stage aggregation (monthly partial sum -> global sum) to avoid full-period shuffle overflow."""
    monthly_partial = (
        silver_df.filter(~F.col("is_system_page"))
        .withColumn("ym", F.date_format("event_date", "yyyy-MM"))
        .groupBy("ym", "lang", "page_title")
        .agg(F.sum("view_count").cast("bigint").alias("month_views"))
    )
    global_page_totals = monthly_partial.groupBy("lang", "page_title").agg(
        F.sum("month_views").cast("bigint").alias("total_views")
    )
    w_rank = Window.partitionBy("lang").orderBy(F.desc("total_views"))
    w_lang = Window.partitionBy("lang")
    w_cum = Window.partitionBy("lang").orderBy(F.desc("total_views")).rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    return (
        global_page_totals.withColumn("rank", F.row_number().over(w_rank))
        .withColumn("lang_total_views", F.sum("total_views").over(w_lang))
        .withColumn("cum_views", F.sum("total_views").over(w_cum))
        .withColumn("cum_share", (F.col("cum_views") / F.col("lang_total_views")).cast("double"))
    )


def select_candidate_pages(pivoted_df: DataFrame) -> DataFrame:
    """Candidate Pages filter reducing >15M long-tail pages down to ~250k-350k active pages."""
    hourly_hits = pivoted_df.filter(
        (~F.col("is_system_page"))
        & (
            ((F.col("lang") == "en") & (F.col("total_views") >= V_MIN_EN))
            | ((F.col("lang") == "vi") & (F.col("total_views") >= V_MIN_VI))
        )
    ).select("lang", "page_title")

    daily_hits = (
        pivoted_df.filter(~F.col("is_system_page"))
        .withColumn("event_date", F.to_date("event_hour"))
        .groupBy("lang", "page_title", "event_date")
        .agg(F.sum("total_views").alias("day_views"))
        .filter(
            ((F.col("lang") == "en") & (F.col("day_views") >= D_MIN_EN))
            | ((F.col("lang") == "vi") & (F.col("day_views") >= D_MIN_VI))
        )
        .select("lang", "page_title")
    )
    return hourly_hits.union(daily_hits).distinct()


def compute_baselines_pre_t(pivoted_df: DataFrame, cutoff_ts: str) -> DataFrame:
    """
    STRICTLY < cutoff_T (zero look-ahead leakage!).
    Computes 14-day diurnal baseline (mu_14d, sigma_14d) per (lang, page_title, hour_of_day)
    using the 14 days immediately preceding cutoff_T.
    """
    pre_t = pivoted_df.filter(
        (F.col("event_hour") < F.to_timestamp(F.lit(cutoff_ts)))
        & (F.col("event_hour") >= F.to_timestamp(F.lit(cutoff_ts)) - F.expr("INTERVAL 14 DAYS"))
    )
    candidates_pre_t = select_candidate_pages(pre_t)
    return (
        pre_t.join(candidates_pre_t, on=["lang", "page_title"], how="inner")
        .withColumn("hour_of_day", F.hour("event_hour"))
        .groupBy("lang", "page_title", "hour_of_day")
        .agg(
            F.avg("total_views").cast("double").alias("mu_14d"),
            F.coalesce(F.stddev_samp("total_views"), F.lit(0.0)).cast("double").alias("sigma_14d"),
            F.count("*").cast("int").alias("sample_days"),
        )
    )


def compute_hourly_and_daily_attention(pivoted_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    candidates = select_candidate_pages(pivoted_df)
    cand_hourly = (
        pivoted_df.join(candidates, on=["lang", "page_title"], how="inner")
        .withColumn("event_date", F.to_date("event_hour"))
        .withColumn("hour_of_day", F.hour("event_hour"))
        .withColumn("epoch_sec", F.unix_timestamp("event_hour"))
    )

    # 14-day rolling same-hour-of-day baseline (strictly preceding 14 days)
    w_diurnal_14d = (
        Window.partitionBy("lang", "page_title", "hour_of_day")
        .orderBy("epoch_sec")
        .rangeBetween(-14 * 86400, -86400)
    )
    w_week = (
        Window.partitionBy("lang", "page_title")
        .orderBy("epoch_sec")
        .rangeBetween(-3 * 86400, 3 * 86400)
    )

    hourly_att = (
        cand_hourly.withColumn("mu_14d", F.avg("total_views").over(w_diurnal_14d))
        .withColumn("sigma_14d", F.stddev_samp("total_views").over(w_diurnal_14d))
        .withColumn("z_diurnal", compute_diurnal_z_score(F.col("total_views"), F.col("mu_14d"), F.col("sigma_14d")))
        .withColumn("growth_ratio", compute_growth_ratio(F.col("total_views"), F.col("mu_14d")))
        .withColumn("mobile_share", (F.col("mobile_views") / F.greatest(F.col("total_views"), F.lit(1))).cast("float"))
        .withColumn("active_hours_in_week", F.count("*").over(w_week))
        .withColumn(
            "is_suspected_scraper",
            (F.col("total_views") >= 10000) & (F.col("mobile_share") < 0.01) & (F.col("active_hours_in_week") == 1),
        )
        .drop("epoch_sec")
    )

    # Daily Z_daily for Sustained Attention (>= 3 consecutive days)
    daily_base = (
        cand_hourly.groupBy("lang", "page_title", "event_date")
        .agg(F.sum("total_views").cast("bigint").alias("day_views"))
        .withColumn("day_epoch", F.unix_timestamp(F.col("event_date").cast("timestamp")))
    )
    w_day_14d = (
        Window.partitionBy("lang", "page_title")
        .orderBy("day_epoch")
        .rangeBetween(-14 * 86400, -86400)
    )
    daily_att = (
        daily_base.withColumn("mu_day_14d", F.avg("day_views").over(w_day_14d))
        .withColumn("sigma_day_14d", F.stddev_samp("day_views").over(w_day_14d))
        .withColumn("z_daily", compute_daily_z_score(F.col("day_views"), F.col("mu_day_14d"), F.col("sigma_day_14d")))
        .withColumn("excess_views", F.greatest(F.col("day_views") - F.coalesce(F.col("mu_day_14d"), F.lit(0.0)), F.lit(0.0)))
        .drop("day_epoch")
    )
    return hourly_att, daily_att


def compute_dense_acf_recurring(spark: SparkSession, hourly_att: DataFrame) -> DataFrame:
    """
    Computes dense zero-filled hourly grid ACF(24h, 168h) ONLY on Recurring Candidates
    (>= 48 active hours in period -> ~40k-60k pages, shuffle < 1.5 GB).
    """
    bounds = hourly_att.agg(F.min("event_hour").alias("min_h"), F.max("event_hour").alias("max_h")).collect()[0]
    min_h, max_h = bounds["min_h"], bounds["max_h"]
    if min_h is None or max_h is None:
        return spark.createDataFrame([], "lang STRING, page_title STRING, acf_24h DOUBLE, acf_168h DOUBLE")

    recurring_cands = (
        hourly_att.groupBy("lang", "page_title")
        .agg(F.count("*").alias("active_hours"))
        .filter(F.col("active_hours") >= 48)
        .select("lang", "page_title")
        .withColumn("page_id", F.monotonically_increasing_id())
    )

    hour_grid = spark.sql(
        f"SELECT explode(sequence(TIMESTAMP '{min_h}', TIMESTAMP '{max_h}', INTERVAL 1 HOUR)) AS event_hour"
    ).withColumn("hour_idx", F.row_number().over(Window.orderBy("event_hour")).cast("smallint"))

    dense = (
        recurring_cands.crossJoin(F.broadcast(hour_grid))
        .join(
            hourly_att.select("lang", "page_title", "event_hour", "total_views"),
            on=["lang", "page_title", "event_hour"],
            how="left",
        )
        .select(
            "page_id",
            "lang",
            "page_title",
            "hour_idx",
            F.coalesce(F.col("total_views"), F.lit(0)).cast("int").alias("v"),
        )
    )

    w_p = Window.partitionBy("page_id").orderBy("hour_idx")
    with_lags = dense.withColumn("v_lag24", F.lag("v", 24).over(w_p)).withColumn("v_lag168", F.lag("v", 168).over(w_p))

    return with_lags.groupBy("lang", "page_title").agg(
        F.coalesce(F.corr("v", "v_lag24"), F.lit(0.0)).alias("acf_24h"),
        F.coalesce(F.corr("v", "v_lag168"), F.lit(0.0)).alias("acf_168h"),
    )


def classify_attention_profiles(hourly_att: DataFrame, daily_att: DataFrame, acf_df: DataFrame) -> DataFrame:
    """Transparent 3-class classification: short_lived, sustained, recurring."""
    hourly_summary = hourly_att.groupBy("lang", "page_title").agg(
        F.max("z_diurnal").alias("peak_z_diurnal"),
        F.max("growth_ratio").alias("peak_growth_ratio"),
        F.max("total_views").alias("peak_hourly_views"),
        F.sum(F.when(F.col("z_diurnal") >= 2.0, 1).otherwise(0)).alias("hours_above_z2"),
        F.max(F.col("is_suspected_scraper").cast("int")).cast("boolean").alias("has_scraper_flag"),
    )

    daily_summary = daily_att.groupBy("lang", "page_title").agg(
        F.sum(F.when(F.col("z_daily") >= 2.0, 1).otherwise(0)).alias("days_above_z2"),
        F.sum("excess_views").alias("total_excess_views"),
    )

    joined = (
        hourly_summary.join(daily_summary, on=["lang", "page_title"], how="left")
        .join(acf_df, on=["lang", "page_title"], how="left")
        .fillna({"days_above_z2": 0, "total_excess_views": 0.0, "acf_24h": 0.0, "acf_168h": 0.0})
    )

    return joined.withColumn(
        "attention_class",
        F.when(F.col("has_scraper_flag"), F.lit("suspected_scraper"))
        .when(F.col("days_above_z2") >= 3, F.lit("sustained"))
        .when(
            (F.col("peak_z_diurnal") >= 3.5)
            & (F.col("peak_growth_ratio") >= 5.0)
            & (F.col("hours_above_z2").between(1, 48)),
            F.lit("short_lived"),
        )
        .when((F.col("acf_168h") >= 0.45) | (F.col("acf_24h") >= 0.60), F.lit("recurring"))
        .otherwise(F.lit("baseline")),
    )


def export_batch_to_clickhouse(
    project_traffic: DataFrame,
    hourly_att: DataFrame,
    pivoted_df: DataFrame,
    cutoff_ts: str,
) -> None:
    """Exports finalized (< cutoff_T) rows to ClickHouse using exact SinkPredicate and updates cutoff_T."""
    jdbc_url, props = clickhouse_jdbc_props()

    # 1. Tier-1 Reconciliation Table: 100% of unfiltered views (< cutoff_T)
    batch_proj = project_traffic.filter(F.col("event_hour") < F.to_timestamp(F.lit(cutoff_ts))).select(
        "event_hour", "lang", "access_type", "total_views", "active_pages"
    )
    batch_proj.write.jdbc(jdbc_url, "serving.batch_project_traffic_hourly", mode="append", properties=props)

    # 2. Tier-2 Serving Table: Deterministic SinkPredicate (< cutoff_T)
    filtered_pre_t = apply_sink_filter(pivoted_df.filter(F.col("event_hour") < F.to_timestamp(F.lit(cutoff_ts))))
    batch_pages = (
        filtered_pre_t.join(
            hourly_att.select("event_hour", "lang", "page_title", "z_diurnal"),
            on=["event_hour", "lang", "page_title"],
            how="left",
        )
        .select(
            "event_hour",
            "lang",
            "page_title",
            "desktop_views",
            "mobile_views",
            "total_views",
            F.coalesce(F.col("z_diurnal"), F.lit(0.0)).cast("float").alias("z_score"),
        )
    )
    batch_pages.write.jdbc(jdbc_url, "serving.batch_pageviews_filtered", mode="append", properties=props)

    # 3. Advance Lambda boundary T in serving.lambda_cutoff_control after both writes commit
    cutoff_df = pivoted_df.sparkSession.createDataFrame(
        [("main", cutoff_ts)],
        "pipeline_id STRING, cutoff_str STRING",
    ).select(
        "pipeline_id",
        F.to_timestamp("cutoff_str", "yyyy-MM-dd HH:mm:ss").alias("cutoff_hour"),
        F.current_timestamp().alias("updated_at"),
    )
    cutoff_df.write.jdbc(jdbc_url, "serving.lambda_cutoff_control", mode="append", properties=props)
    logger.info("Exported finalized Batch views and advanced cutoff_T -> %s in ClickHouse.", cutoff_ts)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Batch Silver -> Gold Iceberg Analytics & ClickHouse Export.")
    p.add_argument("--cutoff-ts", default="2024-09-07 00:00:00", help="Lambda boundary T (UTC 'YYYY-MM-DD HH:MM:SS')")
    p.add_argument("--silver-table", default="lakehouse.silver.pageviews_hourly")
    p.add_argument("--skip-clickhouse-export", action="store_true")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    spark = build_lakehouse_spark("Batch-Silver-To-Gold")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    silver_df = spark.table(args.silver_table)
    pivoted_df = pivot_page_hourly_views(silver_df).cache()

    project_traffic = build_project_traffic_hourly(silver_df)
    project_traffic.writeTo("lakehouse.gold.project_traffic_hourly").createOrReplace()

    longtail = build_longtail_two_stage(silver_df)
    longtail.writeTo("lakehouse.gold.longtail_distribution").createOrReplace()

    baselines_pre_t = compute_baselines_pre_t(pivoted_df, args.cutoff_ts)
    baselines_pre_t.writeTo("lakehouse.gold.hourly_page_baselines_pre_T").createOrReplace()
    logger.info("Saved pre-T baselines (< %s): %d rows.", args.cutoff_ts, baselines_pre_t.count())

    hourly_att, daily_att = compute_hourly_and_daily_attention(pivoted_df)
    hourly_att.writeTo("lakehouse.gold.page_hourly_attention").createOrReplace()
    daily_att.writeTo("lakehouse.gold.page_daily_attention").createOrReplace()

    acf_df = compute_dense_acf_recurring(spark, hourly_att)
    profiles = classify_attention_profiles(hourly_att, daily_att, acf_df)
    profiles.writeTo("lakehouse.gold.page_attention_profiles").createOrReplace()

    if not args.skip_clickhouse_export:
        export_batch_to_clickhouse(project_traffic, hourly_att, pivoted_df, args.cutoff_ts)

    pivoted_df.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
