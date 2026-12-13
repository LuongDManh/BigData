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

from src.processing.constants import (
    ALPHA_DAILY,
    ALPHA_HOURLY,
    BETA_GROWTH,
    D_MIN_EN,
    D_MIN_VI,
    SYSTEM_PAGE_REGEX,
    TARGET_DOMAINS,
    V_MIN_EN,
    V_MIN_VI,
    V_SINK_EN,
    V_SINK_VI,
)


def clean_parsed_pageviews(df: DataFrame) -> DataFrame:
    """
    Shared row-level normalization (used identically by BOTH Batch and Streaming):
      - Filters en/en.m/vi/vi.m, drops invalid rows
      - Native JVM `try_url_decode` (zero Python UDFs) + whitespace -> '_'
      - Flags `is_system_page`
    """
    return (
        df.filter(F.col("domain_code").isin(TARGET_DOMAINS))
        .filter(F.col("raw_title").isNotNull() & (F.col("raw_title") != "") & (F.col("raw_title") != "-"))
        .filter(F.col("view_count").isNotNull() & (F.col("view_count") > 0))
        .withColumn("lang", F.when(F.col("domain_code").startswith("en"), F.lit("en")).otherwise(F.lit("vi")))
        .withColumn(
            "access_type",
            F.when(F.col("domain_code").endswith(".m"), F.lit("mobile")).otherwise(F.lit("desktop")),
        )
        # Fast-path Spark 3.5.3-safe native JVM URL decode (skips regex/decode for ~90% titles with no '%'):
        # 1) Only run url_decode when raw_title contains '%' and has no malformed '%' sequence;
        # 2) Preserve literal '+' (e.g., C++) before url_decode.
        .withColumn(
            "decoded_title",
            F.when(
                ~F.col("raw_title").contains("%") | F.col("raw_title").rlike(r"%(?![0-9A-Fa-f]{2})"),
                F.col("raw_title"),
            ).otherwise(F.expr("url_decode(regexp_replace(raw_title, '\\\\+', '%2B'))")),
        )
        .withColumn("page_title", F.regexp_replace(F.trim(F.col("decoded_title")), r"\s+", "_"))
        .filter((F.col("page_title") != "") & (F.col("page_title") != "-"))
        .withColumn("event_date", F.to_date(F.col("event_hour")))
        .withColumn("is_system_page", F.col("page_title").rlike(SYSTEM_PAGE_REGEX))
    )


def normalize_parsed_pageviews(df: DataFrame) -> DataFrame:
    """Batch Silver normalization + mandatory post-URL-decode GROUP BY deduplication."""
    cleaned = clean_parsed_pageviews(df)
    return cleaned.groupBy(
        "event_hour",
        "event_date",
        "lang",
        "access_type",
        "page_title",
        "is_system_page",
    ).agg(F.sum(F.col("view_count").cast("bigint")).cast("int").alias("view_count"))


def parse_raw_wikimedia_text_lines(raw_text_df: DataFrame, event_hour_col: Column) -> DataFrame:
    """Parses space-delimited Wikimedia pageview lines (`domain title views 0`) using native split."""
    # Pre-filter target domain prefixes before split() to skip ~65% of non-en/vi Wikimedia lines
    filtered_raw = raw_text_df.filter(
        F.col("value").startswith("en ")
        | F.col("value").startswith("en.m ")
        | F.col("value").startswith("vi ")
        | F.col("value").startswith("vi.m ")
    )
    parts = F.split(F.col("value"), " ")
    parsed = filtered_raw.select(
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
