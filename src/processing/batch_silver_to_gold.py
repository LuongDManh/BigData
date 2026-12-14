#!/usr/bin/env python3
"""
Batch Silver -> Gold Analytics & Idempotent ClickHouse Serving Export (aligned with v5).
Includes:
  - Complete mathematical classification rules:
      * Short-lived Burst: peak_hourly_views >= V_min(lang), peak_z >= 3.5, peak_R >= 5.0,
        1 <= hours_above_z2 <= 48, and half-life tau_1/2 <= 24h.
      * Sustained Attention: max_consecutive_days_z2 >= 3 (gaps-and-islands) AND top 1% excess views.
      * Recurring Attention: (acf_168h >= 0.45 OR acf_24h >= 0.60) AND peak_to_cycle_mean_ratio < 2.5.
  - Idempotent ClickHouse export (clears target range / truncates summary tables before insert so
    daily Airflow runs NEVER duplicate history or double-count Batch MV!).
  - Exports `page_attention_profiles` to ClickHouse so Grafana Panel 7 is populated.
  - Optional `--enable-langlinks` Stretch Goal computing en <-> vi lag cross-correlation r(delta_tau).
"""

from __future__ import annotations

import argparse
import logging
import os

import clickhouse_connect
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.processing.common_transforms import (
    D_MIN_EN,
    D_MIN_VI,
    V_MIN_EN,
    V_MIN_VI,
    V_SINK_EN,
    V_SINK_VI,
    apply_sink_filter,
    compute_daily_z_score,
    compute_diurnal_z_score,
    compute_growth_ratio,
    pivot_page_hourly_views,
)
from src.processing.clickhouse_writer import write_df_to_clickhouse
from src.processing.constants import min_recurring_active_hours
from src.processing.spark_session_factory import build_lakehouse_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("batch_silver_to_gold")


def clickhouse_jdbc_props() -> tuple[str, dict[str, str]]:
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local")
    port = os.getenv("CLICKHOUSE_HTTP_PORT", "8123")
    url = (
        f"jdbc:clickhouse://{host}:{port}/serving"
        "?use_time_zone=UTC&use_server_time_zone=true&max_partitions_per_insert_block=1000"
    )
    props = {
        "user": os.getenv("CLICKHOUSE_USER", "bdsp_admin"),
        "password": os.getenv("CLICKHOUSE_PASSWORD", ""),
        "driver": "com.clickhouse.jdbc.ClickHouseDriver",
        "batchsize": "50000",
        "typeMappings": "UInt64=java.lang.Long,UInt32=java.lang.Integer",
    }
    return url, props


def make_ch_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse.bdsp.svc.cluster.local"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "bdsp_admin"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )


def build_project_traffic_hourly(silver_df: DataFrame) -> DataFrame:
    return silver_df.groupBy("event_hour", "event_date", "lang", "access_type").agg(
        F.sum("view_count").cast("bigint").alias("total_views"),
        F.count("*").cast("bigint").alias("active_pages"),
    )


def build_longtail_two_stage(silver_df: DataFrame) -> DataFrame:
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
    """Aligns candidate floor with V_SINK (100/10) so every ClickHouse-eligible page has a pre-T baseline."""
    hourly_hits = pivoted_df.filter(
        (~F.col("is_system_page"))
        & (
            ((F.col("lang") == "en") & (F.col("total_views") >= V_SINK_EN))
            | ((F.col("lang") == "vi") & (F.col("total_views") >= V_SINK_VI))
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

    daily_base = (
        cand_hourly.groupBy("lang", "page_title", "event_date")
        .agg(
            F.sum("total_views").cast("bigint").alias("day_views"),
            F.max("total_views").cast("bigint").alias("day_peak_hourly"),
        )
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
    bounds = hourly_att.agg(F.min("event_hour").alias("min_h"), F.max("event_hour").alias("max_h")).collect()[0]
    min_h, max_h = bounds["min_h"], bounds["max_h"]
    if min_h is None or max_h is None:
        return spark.createDataFrame([], "lang STRING, page_title STRING, acf_24h DOUBLE, acf_168h DOUBLE")

    total_hours = max(1, int((max_h - min_h).total_seconds() // 3600) + 1)
    min_active = min_recurring_active_hours(total_hours)
    logger.info("Dense ACF span=%d hours [%s .. %s] -> active_hours floor=%d", total_hours, min_h, max_h, min_active)

    recurring_cands = (
        hourly_att.groupBy("lang", "page_title")
        .agg(F.count("*").alias("active_hours"))
        .filter(F.col("active_hours") >= min_active)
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
        F.coalesce(F.nanvl(F.corr("v", "v_lag24"), F.lit(0.0)), F.lit(0.0)).alias("acf_24h"),
        F.coalesce(F.nanvl(F.corr("v", "v_lag168"), F.lit(0.0)), F.lit(0.0)).alias("acf_168h"),
    )


def classify_attention_profiles(hourly_att: DataFrame, daily_att: DataFrame, acf_df: DataFrame) -> DataFrame:
    """
    Complete mathematical classification per v5 spec:
      - Short-lived: peak_views >= V_min(lang), peak_z >= 3.5, peak_R >= 5.0, 1 <= hours_z2 <= 48, half_life <= 24h
      - Sustained:   max_consecutive_days_z2 >= 3 AND total_excess_views in top 1% of language
      - Recurring:   (acf_168h >= 0.45 OR acf_24h >= 0.60) AND peak_to_cycle_mean_ratio < 2.5
    """
    # 1. Exact Half-life tau_1/2 on zero-filled [peak_hour + 1h .. peak_hour + 24h] probe:
    #    Handles missing 0-view hours cleanly; if views stay above half-peak for all 24h -> 999.0 (not short-lived).
    w_peak = Window.partitionBy("lang", "page_title").orderBy(F.desc("z_diurnal"), F.desc("total_views"))
    peaks = (
        hourly_att.withColumn("rn", F.row_number().over(w_peak))
        .filter(F.col("rn") == 1)
        .select(
            "lang",
            "page_title",
            F.col("event_hour").alias("peak_hour"),
            F.col("total_views").alias("peak_views_at_max"),
            F.coalesce(F.col("mu_14d"), F.lit(0.0)).alias("peak_mu"),
        )
    )
    offsets_24h = hourly_att.sparkSession.range(1, 25).select(F.col("id").cast("int").alias("offset_h"))
    half_life_df = (
        peaks.crossJoin(F.broadcast(offsets_24h))
        .withColumn("probe_hour", F.expr("peak_hour + make_interval(0, 0, 0, 0, offset_h, 0, 0)"))
        .join(
            hourly_att.select("lang", "page_title", F.col("event_hour").alias("probe_hour"), "total_views"),
            on=["lang", "page_title", "probe_hour"],
            how="left",
        )
        .withColumn("probe_views", F.coalesce(F.col("total_views"), F.lit(0)))
        .filter(F.col("probe_views") <= (F.col("peak_mu") + 0.5 * (F.col("peak_views_at_max") - F.col("peak_mu"))))
        .groupBy("lang", "page_title")
        .agg(F.min("offset_h").cast("double").alias("half_life_hours"))
    )

    hourly_summary = hourly_att.groupBy("lang", "page_title").agg(
        F.max("z_diurnal").alias("peak_z_diurnal"),
        F.max("growth_ratio").alias("peak_growth_ratio"),
        F.max("total_views").alias("peak_hourly_views"),
        F.sum(F.when(F.col("z_diurnal") >= 2.0, 1).otherwise(0)).alias("hours_above_z2"),
        F.max(F.col("is_suspected_scraper").cast("int")).cast("boolean").alias("has_scraper_flag"),
    )

    # 2. Consecutive days >= 3 (gaps-and-islands) & peak-to-cycle-mean ratio
    w_consec = Window.partitionBy("lang", "page_title").orderBy("event_date")
    consec_runs = (
        daily_att.filter(F.col("z_daily") >= 2.0)
        .withColumn("rn", F.row_number().over(w_consec))
        .withColumn("grp", F.date_sub(F.col("event_date"), F.col("rn")))
        .groupBy("lang", "page_title", "grp")
        .agg(F.count("*").alias("streak_days"))
        .groupBy("lang", "page_title")
        .agg(F.max("streak_days").alias("max_consecutive_days_z2"))
    )

    daily_summary = (
        daily_att.groupBy("lang", "page_title")
        .agg(
            F.sum(F.when(F.col("z_daily") >= 2.0, 1).otherwise(0)).alias("days_above_z2"),
            F.sum("excess_views").alias("total_excess_views"),
            (F.max("day_peak_hourly") / F.greatest(F.avg("day_peak_hourly"), F.lit(1.0))).alias("peak_to_cycle_mean_ratio"),
        )
        .withColumn("excess_pct_rank", F.percent_rank().over(Window.partitionBy("lang").orderBy("total_excess_views")))
    )

    joined = (
        hourly_summary.join(half_life_df, on=["lang", "page_title"], how="left")
        .join(daily_summary, on=["lang", "page_title"], how="left")
        .join(consec_runs, on=["lang", "page_title"], how="left")
        .join(acf_df, on=["lang", "page_title"], how="left")
        .fillna(
            {
                "half_life_hours": 999.0,
                "days_above_z2": 0,
                "max_consecutive_days_z2": 0,
                "total_excess_views": 0.0,
                "excess_pct_rank": 0.0,
                "peak_to_cycle_mean_ratio": 99.0,
                "acf_24h": 0.0,
                "acf_168h": 0.0,
            }
        )
    )

    meets_v_min = ((F.col("lang") == "en") & (F.col("peak_hourly_views") >= V_MIN_EN)) | (
        (F.col("lang") == "vi") & (F.col("peak_hourly_views") >= V_MIN_VI)
    )

    return joined.withColumn(
        "attention_class",
        F.when(F.col("has_scraper_flag"), F.lit("suspected_scraper"))
        .when((F.col("max_consecutive_days_z2") >= 3) & (F.col("excess_pct_rank") >= 0.99), F.lit("sustained"))
        .when(
            meets_v_min
            & (F.col("peak_z_diurnal") >= 3.5)
            & (F.col("peak_growth_ratio") >= 5.0)
            & F.col("hours_above_z2").between(1, 48)
            & (F.col("half_life_hours") <= 24.0),
            F.lit("short_lived"),
        )
        .when(
            ((F.col("acf_168h") >= 0.45) | (F.col("acf_24h") >= 0.60)) & (F.col("peak_to_cycle_mean_ratio") < 2.5),
            F.lit("recurring"),
        )
        .otherwise(F.lit("baseline")),
    )


def compute_multilingual_correlations(spark: SparkSession, hourly_att: DataFrame, langlinks_path: str) -> DataFrame:
    """Stretch Goal: Cross-correlation r(delta_tau) for delta_tau in [-24h, +24h] across paired en <-> vi pages."""
    lang_map = spark.read.option("sep", "\t").option("header", "true").csv(langlinks_path)
    en_z = hourly_att.filter(F.col("lang") == "en").select(
        F.col("page_title").alias("en_page_title"), "event_hour", F.col("z_diurnal").alias("z_en")
    )
    vi_z = hourly_att.filter(F.col("lang") == "vi").select(
        F.col("page_title").alias("vi_page_title"), "event_hour", F.col("z_diurnal").alias("z_vi")
    )

    lags = spark.range(-24, 25).select(F.col("id").cast("int").alias("lag_hours"))
    paired = (
        lang_map.join(en_z, on="en_page_title", how="inner")
        .crossJoin(F.broadcast(lags))
        .withColumn("shifted_hour", F.expr("event_hour + make_interval(0, 0, 0, 0, lag_hours, 0, 0)"))
        .join(
            vi_z,
            (F.col("vi_page_title") == vi_z["vi_page_title"]) & (F.col("shifted_hour") == vi_z["event_hour"]),
            how="inner",
        )
        .groupBy(lang_map["vi_page_title"], lang_map["en_page_title"], "lag_hours")
        .agg(F.corr("z_en", "z_vi").alias("corr_val"), F.count("*").alias("overlap_hours"))
        .filter((F.col("overlap_hours") >= 24) & F.col("corr_val").isNotNull())
    )
    w_best = Window.partitionBy("vi_page_title", "en_page_title").orderBy(F.desc("corr_val"))
    return (
        paired.withColumn("rn", F.row_number().over(w_best))
        .filter(F.col("rn") == 1)
        .select(
            "vi_page_title",
            "en_page_title",
            F.col("lag_hours").cast("smallint").alias("best_lag_hours"),
            F.col("corr_val").cast("float").alias("max_correlation"),
            F.col("overlap_hours").cast("int").alias("overlap_hours"),
        )
    )


def export_batch_to_clickhouse_idempotent(
    project_traffic: DataFrame,
    hourly_att: DataFrame,
    pivoted_df: DataFrame,
    profiles: DataFrame,
    cutoff_ts: str,
    export_start_ts: str | None = None,
    longtail_df: DataFrame | None = None,
    multilingual_df: DataFrame | None = None,
) -> None:
    """
    Idempotent ClickHouse Batch export:
      - If `export_start_ts` is given (daily incremental Airflow run), deletes [export_start_ts, cutoff_ts)
        synchronously before appending so re-runs never duplicate history.
      - Otherwise (full rebuild), truncates batch tables & batch daily MV before inserting < cutoff_ts.
      - Always refreshes `serving.page_attention_profiles` (populates Grafana Panel 7).
    """
    ch = make_ch_client()
    jdbc_url, props = clickhouse_jdbc_props()

    if export_start_ts:
        cond = f"event_hour >= '{export_start_ts}' AND event_hour < '{cutoff_ts}'"
        ch.command(f"ALTER TABLE serving.batch_project_traffic_hourly DELETE WHERE {cond} SETTINGS mutations_sync = 1")
        ch.command(f"ALTER TABLE serving.batch_pageviews_filtered DELETE WHERE {cond} SETTINGS mutations_sync = 1")
        ch.command(
            f"ALTER TABLE serving.batch_daily_page_rollup DELETE WHERE event_date >= toDate('{export_start_ts}') "
            f"AND event_date < toDate('{cutoff_ts}') SETTINGS mutations_sync = 1"
        )
        time_filter = (F.col("event_hour") >= F.to_timestamp(F.lit(export_start_ts))) & (
            F.col("event_hour") < F.to_timestamp(F.lit(cutoff_ts))
        )
    else:
        ch.command("TRUNCATE TABLE serving.batch_project_traffic_hourly")
        ch.command("TRUNCATE TABLE serving.batch_pageviews_filtered")
        ch.command("TRUNCATE TABLE serving.batch_daily_page_rollup")
        time_filter = F.col("event_hour") < F.to_timestamp(F.lit(cutoff_ts))

    # 1. Tier-1 (100% unfiltered views)
    write_df_to_clickhouse(
        project_traffic.filter(time_filter).select(
            "event_hour", "lang", "access_type", "total_views", "active_pages"
        ),
        "serving.batch_project_traffic_hourly",
    )

    # 2. Tier-2 (exact SinkPredicate)
    filtered_slice = apply_sink_filter(pivoted_df.filter(time_filter))
    write_df_to_clickhouse(
        filtered_slice.join(
            hourly_att.select("event_hour", "lang", "page_title", "z_diurnal"),
            on=["event_hour", "lang", "page_title"],
            how="left",
        ).select(
            "event_hour",
            "lang",
            "page_title",
            "desktop_views",
            "mobile_views",
            "total_views",
            F.coalesce(F.col("z_diurnal"), F.lit(0.0)).cast("float").alias("z_score"),
        ),
        "serving.batch_pageviews_filtered",
    )

    # 3. Export classified attention profiles (populates Grafana Panel 7)
    ch.command("TRUNCATE TABLE serving.page_attention_profiles")
    write_df_to_clickhouse(
        profiles.select(
            "lang",
            "page_title",
            "attention_class",
            F.col("peak_z_diurnal").cast("float"),
            F.col("peak_growth_ratio").cast("float"),
            F.col("peak_hourly_views").cast("bigint"),
            F.col("hours_above_z2").cast("int"),
            F.col("days_above_z2").cast("int"),
            F.col("total_excess_views").cast("double"),
            F.col("acf_24h").cast("float"),
            F.col("acf_168h").cast("float"),
        ),
        "serving.page_attention_profiles",
    )

    # 4. Export Top-50k Long-tail CCDF distribution per language (< 5 MB)
    if longtail_df is not None:
        ch.command("TRUNCATE TABLE serving.longtail_distribution")
        write_df_to_clickhouse(
            longtail_df.filter(F.col("rank") <= 50000).select(
                "lang", "page_title", "rank", "total_views", "cum_share"
            ),
            "serving.longtail_distribution",
        )

    # 5. Optional Stretch Goal: multilingual correlations
    if multilingual_df is not None:
        ch.command("TRUNCATE TABLE serving.multilingual_correlations")
        write_df_to_clickhouse(multilingual_df, "serving.multilingual_correlations")

    # 5. Advance Lambda boundary T atomically after all writes succeed
    ch.command(
        f"INSERT INTO serving.lambda_cutoff_control (pipeline_id, cutoff_hour, updated_at) "
        f"VALUES ('main', toDateTime('{cutoff_ts}', 'UTC'), now())"
    )
    logger.info("Idempotently exported Batch views + profiles and advanced cutoff_T -> %s.", cutoff_ts)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Batch Silver -> Gold Iceberg Analytics & Idempotent ClickHouse Export.")
    p.add_argument("--cutoff-ts", default="2024-09-07 00:00:00", help="Lambda boundary T (UTC 'YYYY-MM-DD HH:MM:SS')")
    p.add_argument("--export-start-ts", default=None, help="Optional incremental ClickHouse export start UTC")
    p.add_argument("--silver-table", default="lakehouse.silver.pageviews_hourly")
    p.add_argument("--enable-langlinks", action="store_true", help="Compute Stretch Goal en <-> vi cross-correlation")
    p.add_argument("--langlinks-path", default="s3a://bronze/wikimedia_meta/dim_page_lang_map.tsv.gz")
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

    hourly_att, daily_att = compute_hourly_and_daily_attention(pivoted_df)
    hourly_att.writeTo("lakehouse.gold.page_hourly_attention").createOrReplace()
    daily_att.writeTo("lakehouse.gold.page_daily_attention").createOrReplace()

    acf_df = compute_dense_acf_recurring(spark, hourly_att)
    profiles = classify_attention_profiles(hourly_att, daily_att, acf_df)
    profiles.writeTo("lakehouse.gold.page_attention_profiles").createOrReplace()

    multilingual_df = None
    if args.enable_langlinks:
        multilingual_df = compute_multilingual_correlations(spark, hourly_att, args.langlinks_path)
        multilingual_df.writeTo("lakehouse.gold.multilingual_correlations").createOrReplace()

    if not args.skip_clickhouse_export:
        export_batch_to_clickhouse_idempotent(
            project_traffic,
            hourly_att,
            pivoted_df,
            profiles,
            args.cutoff_ts,
            export_start_ts=args.export_start_ts,
            longtail_df=longtail,
            multilingual_df=multilingual_df,
        )

    pivoted_df.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
