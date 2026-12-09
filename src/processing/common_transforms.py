"""
Shared Native PySpark Transformation & Attention Metric Primitives (v5).
Used identically by BOTH Spark Batch (`batch_bronze_to_silver_daily.py`) and
Spark Structured Streaming (`stream_speed_layer.py`) to eliminate Lambda dual-logic drift.
- 100% Spark native JVM SQL expressions (ZERO Python UDFs)
- Drops Wikimedia field 4 (`total_response_size`, always 0)
- Deduplicates post-URL-decode title collisions via GROUP BY
- Defines deterministic stateless SinkPredicate (`total_views >= V_sink(lang)`)
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, functions as F

TARGET_DOMAINS = ["en", "en.m", "vi", "vi.m"]

# Deterministic stateless sink thresholds (v5):
# V_min (burst floor) = 5 x V_sink, guaranteeing 100% of burst-eligible rows enter ClickHouse.
V_SINK_EN = 100
V_SINK_VI = 10
V_MIN_EN = 500
V_MIN_VI = 50
D_MIN_EN = 1000
D_MIN_VI = 100

# Attention metric smoothing constants (Laplace smoothing + cold-start safety)
ALPHA_HOURLY = 5.0
BETA_GROWTH = 20.0
ALPHA_DAILY = 100.0

SYSTEM_PAGE_REGEX = (
    r"^(Main_Page|Trang_Chính|Search)$|"
    r"^(Special:|Đặc_biệt:|File:|Tập_tin:|Wikipedia:|Category:|Thể_loại:|"
    r"Portal:|Cổng_thông_tin:|Help:|Trợ_giúp:|Talk:|Thảo_luận:|User:|Thành_viên:)"
)


def normalize_parsed_pageviews(df: DataFrame) -> DataFrame:
    """
    Expects input DataFrame with columns:
      `event_hour` (TIMESTAMP), `domain_code` (STRING), `raw_title` (STRING), `view_count` (INT/BIGINT).
    Returns normalized, post-URL-decode deduplicated Silver schema (without response_bytes):
      event_hour, event_date, lang, access_type, page_title, is_system_page, view_count (INT).
    """
    cleaned = (
        df.filter(F.col("domain_code").isin(TARGET_DOMAINS))
        .filter(F.col("raw_title").isNotNull() & (F.col("raw_title") != "") & (F.col("raw_title") != "-"))
        .filter(F.col("view_count").isNotNull() & (F.col("view_count") > 0))
        .withColumn("lang", F.when(F.col("domain_code").startswith("en"), F.lit("en")).otherwise(F.lit("vi")))
        .withColumn(
            "access_type",
            F.when(F.col("domain_code").endswith(".m"), F.lit("mobile")).otherwise(F.lit("desktop")),
        )
        # Native JVM URL decode (Spark 3.5+); falls back to raw_title on malformed percent sequences
        .withColumn("decoded_title", F.coalesce(F.expr("try_url_decode(raw_title)"), F.col("raw_title")))
        .withColumn("page_title", F.regexp_replace(F.trim(F.col("decoded_title")), r"\s+", "_"))
        .filter((F.col("page_title") != "") & (F.col("page_title") != "-"))
        .withColumn("event_date", F.to_date(F.col("event_hour")))
        .withColumn("is_system_page", F.col("page_title").rlike(SYSTEM_PAGE_REGEX))
    )

    # Mandatory post-decode GROUP BY to merge URL-encoding variants into unique primary keys
    deduped = cleaned.groupBy(
        "event_hour",
        "event_date",
        "lang",
        "access_type",
        "page_title",
        "is_system_page",
    ).agg(F.sum(F.col("view_count").cast("bigint")).cast("int").alias("view_count"))

    return deduped


def parse_raw_wikimedia_text_lines(raw_text_df: DataFrame, event_hour_col: Column) -> DataFrame:
    """Parses space-delimited Wikimedia pageview lines (`domain title views 0`) using native split."""
    parts = F.split(F.col("value"), " ")
    parsed = raw_text_df.select(
        event_hour_col.alias("event_hour"),
        parts.getItem(0).alias("domain_code"),
        parts.getItem(1).alias("raw_title"),
        parts.getItem(2).cast("int").alias("view_count"),
    )
    return normalize_parsed_pageviews(parsed)


def pivot_page_hourly_views(silver_df: DataFrame) -> DataFrame:
    """Aggregates desktop + mobile views per (event_hour, lang, page_title, is_system_page)."""
    return silver_df.groupBy("event_hour", "lang", "page_title", "is_system_page").agg(
        F.sum(F.when(F.col("access_type") == "desktop", F.col("view_count")).otherwise(0))
        .cast("bigint")
        .alias("desktop_views"),
        F.sum(F.when(F.col("access_type") == "mobile", F.col("view_count")).otherwise(0))
        .cast("bigint")
        .alias("mobile_views"),
        F.sum(F.col("view_count")).cast("bigint").alias("total_views"),
    )


def apply_sink_filter(
    page_hourly_df: DataFrame,
    v_sink_en: int = V_SINK_EN,
    v_sink_vi: int = V_SINK_VI,
) -> DataFrame:
    """
    Deterministic, stateless, causally-safe SinkPredicate shared by Batch & Streaming:
      !is_system_page AND total_views >= V_sink(lang).
    """
    return page_hourly_df.filter(
        (~F.col("is_system_page"))
        & (
            ((F.col("lang") == "en") & (F.col("total_views") >= v_sink_en))
            | ((F.col("lang") == "vi") & (F.col("total_views") >= v_sink_vi))
        )
    )


def compute_diurnal_z_score(views_col: Column, mu_col: Column, sigma_col: Column) -> Column:
    """Seasonality-adjusted Z-score with Laplace smoothing and Cold-Start (NULL -> 0.0)."""
    mu = F.coalesce(mu_col, F.lit(0.0))
    sigma = F.coalesce(sigma_col, F.lit(0.0))
    return ((views_col.cast("double") - mu) / (sigma + F.lit(ALPHA_HOURLY))).cast("float")


def compute_growth_ratio(views_col: Column, mu_col: Column) -> Column:
    """Smoothed growth ratio R(p, t) with Cold-Start safety."""
    mu = F.coalesce(mu_col, F.lit(0.0))
    return ((views_col.cast("double") + F.lit(BETA_GROWTH)) / (mu + F.lit(BETA_GROWTH))).cast("float")


def compute_daily_z_score(daily_views_col: Column, mu_day_col: Column, sigma_day_col: Column) -> Column:
    """Daily Z-score for Sustained Attention classification (>= 3 consecutive days)."""
    mu = F.coalesce(mu_day_col, F.lit(0.0))
    sigma = F.coalesce(sigma_day_col, F.lit(0.0))
    return ((daily_views_col.cast("double") - mu) / (sigma + F.lit(ALPHA_DAILY))).cast("float")
