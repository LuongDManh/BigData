-- ClickHouse OLAP Serving Schema (aligned with implementation_plan.md v7 — 1-Year Scale, 16 GB RAM on vm-2)
-- Daily partitioning (`toYYYYMMDD`) on Batch tables supports clean single-day partition drops/reloads.
-- Key architectural guarantees:
--   1. Two-Level Exact Ground-Truth Reconciliation:
--        * Tier 1 (100% unfiltered traffic): batch_project_traffic_hourly + speed_project_traffic_hourly (ReplacingMergeTree)
--        * Tier 2 (SinkPredicate V >= V_sink): batch_pageviews_filtered + speed_pageviews_filtered (ReplacingMergeTree)
--   2. Zero SummingMergeTree MV on retryable Streaming tables (prevents double-counting on Exp 5B Kill Driver!).
--   3. Proper Incremental Materialized Views:
--        * SummingMergeTree MV ONLY on append-once finalized Batch (< T)
--        * AggregatingMergeTree MV with idempotent states (maxState, uniqCombinedState) on Speed (>= T)

CREATE DATABASE IF NOT EXISTS serving;

-- ============================================================================
-- 0. Lambda Boundary Control Table (cutoff_T)
-- ============================================================================
CREATE TABLE IF NOT EXISTS serving.lambda_cutoff_control (
    pipeline_id LowCardinality(String),
    cutoff_hour DateTime('UTC'),
    updated_at  DateTime('UTC') DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY pipeline_id;

-- Default v5 demo & reconciliation cutoff: 2024-09-07 00:00 UTC (aligns cleanly with 07/09 Yagi LZ4 buffer)
INSERT INTO serving.lambda_cutoff_control (pipeline_id, cutoff_hour, updated_at)
VALUES ('main', toDateTime('2024-09-07 00:00:00', 'UTC'), now());

-- ============================================================================
-- 1. Tier-1 Exact Reconciliation Tables (100% of unfiltered en+vi traffic)
-- ============================================================================
CREATE TABLE IF NOT EXISTS serving.batch_project_traffic_hourly (
    event_hour   DateTime('UTC'),
    lang         LowCardinality(String),
    access_type  LowCardinality(String),
    total_views  UInt64,
    active_pages UInt64
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_hour)
ORDER BY (lang, access_type, event_hour);

-- Direct Branch 1 write from Spark Structured Streaming (~4 rows/hour, idempotent via monotonic version_ts)
CREATE TABLE IF NOT EXISTS serving.speed_project_traffic_hourly (
    event_hour   DateTime('UTC'),
    lang         LowCardinality(String),
    access_type  LowCardinality(String),
    total_views  UInt64,
    active_pages UInt64,
    version_ts   UInt64
)
ENGINE = ReplacingMergeTree(version_ts)
PARTITION BY toYYYYMMDD(event_hour)
ORDER BY (lang, access_type, event_hour);

CREATE OR REPLACE VIEW serving.v_unified_project_traffic_hourly AS
WITH (
    SELECT argMax(cutoff_hour, updated_at)
    FROM serving.lambda_cutoff_control
    WHERE pipeline_id = 'main'
) AS T
SELECT
    event_hour,
    lang,
    access_type,
    total_views,
    active_pages,
    'batch' AS source
FROM serving.batch_project_traffic_hourly
WHERE event_hour < T
UNION ALL
SELECT
    event_hour,
    lang,
    access_type,
    argMax(total_views, version_ts)  AS total_views,
    argMax(active_pages, version_ts) AS active_pages,
    'stream' AS source
FROM serving.speed_project_traffic_hourly
WHERE event_hour >= T
GROUP BY event_hour, lang, access_type;

-- ============================================================================
-- 2. Tier-2 Serving Tables (Deterministic SinkPredicate: !is_system_page AND total_views >= V_sink)
-- ============================================================================
CREATE TABLE IF NOT EXISTS serving.batch_pageviews_filtered (
    event_hour    DateTime('UTC'),
    lang          LowCardinality(String),
    page_title    String,
    desktop_views UInt64,
    mobile_views  UInt64,
    total_views   UInt64,
    z_score       Float32
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_hour)
ORDER BY (lang, event_hour, page_title);

-- Direct Branch 2 write from Spark Structured Streaming (idempotent via monotonic version_ts)
CREATE TABLE IF NOT EXISTS serving.speed_pageviews_filtered (
    event_hour    DateTime('UTC'),
    lang          LowCardinality(String),
    page_title    String,
    desktop_views UInt64,
    mobile_views  UInt64,
    total_views   UInt64,
    z_stream      Float32,
    version_ts    UInt64
)
ENGINE = ReplacingMergeTree(version_ts)
PARTITION BY toYYYYMMDD(event_hour)
ORDER BY (lang, event_hour, page_title);

-- Fast time-pruned deduplication via argMax (avoids expensive full-table FINAL scans)
CREATE OR REPLACE VIEW serving.v_speed_pageviews_deduped AS
SELECT
    event_hour,
    lang,
    page_title,
    argMax(desktop_views, version_ts) AS desktop_views,
    argMax(mobile_views, version_ts)  AS mobile_views,
    argMax(total_views, version_ts)   AS total_views,
    argMax(z_stream, version_ts)      AS burst_score
FROM serving.speed_pageviews_filtered
WHERE event_hour >= (
    SELECT argMax(cutoff_hour, updated_at)
    FROM serving.lambda_cutoff_control
    WHERE pipeline_id = 'main'
)
GROUP BY event_hour, lang, page_title;

CREATE OR REPLACE VIEW serving.v_unified_pageviews_filtered AS
WITH (
    SELECT argMax(cutoff_hour, updated_at)
    FROM serving.lambda_cutoff_control
    WHERE pipeline_id = 'main'
) AS T
SELECT
    event_hour,
    lang,
    page_title,
    desktop_views,
    mobile_views,
    total_views,
    z_score AS burst_score,
    'batch' AS source
FROM serving.batch_pageviews_filtered
WHERE event_hour < T
UNION ALL
SELECT
    event_hour,
    lang,
    page_title,
    desktop_views,
    mobile_views,
    total_views,
    burst_score,
    'stream' AS source
FROM serving.v_speed_pageviews_deduped;

-- ============================================================================
-- 3. Stretch Goal: Mathematically Sound Incremental Materialized Views
-- ============================================================================
-- MV 1: SummingMergeTree attached ONLY to append-once finalized Batch partitions (< T)
CREATE TABLE IF NOT EXISTS serving.batch_daily_page_rollup (
    event_date    Date,
    lang          LowCardinality(String),
    page_title    String,
    desktop_views UInt64,
    mobile_views  UInt64,
    total_views   UInt64
)
ENGINE = SummingMergeTree((desktop_views, mobile_views, total_views))
PARTITION BY toYYYYMM(event_date)
ORDER BY (lang, event_date, page_title);

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.mv_batch_daily_page_rollup
TO serving.batch_daily_page_rollup
AS SELECT
    toDate(event_hour) AS event_date,
    lang,
    page_title,
    desktop_views,
    mobile_views,
    total_views
FROM serving.batch_pageviews_filtered;

-- MV 2: AggregatingMergeTree with IDEMPOTENT aggregate states on Streaming (>= T)
-- `maxState` and `uniqCombinedState` are mathematically idempotent under retries/replays!
CREATE TABLE IF NOT EXISTS serving.speed_hourly_idempotent_stats (
    event_hour        DateTime('UTC'),
    lang              LowCardinality(String),
    max_page_views    AggregateFunction(max, UInt64),
    max_z_stream      AggregateFunction(max, Float32),
    distinct_hot_pages AggregateFunction(uniqCombined, String)
)
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMMDD(event_hour)
ORDER BY (lang, event_hour);

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.mv_speed_hourly_idempotent_stats
TO serving.speed_hourly_idempotent_stats
AS SELECT
    event_hour,
    lang,
    maxState(total_views)       AS max_page_views,
    maxState(z_stream)          AS max_z_stream,
    uniqCombinedState(page_title) AS distinct_hot_pages
FROM serving.speed_pageviews_filtered
GROUP BY event_hour, lang;

-- ============================================================================
-- 4. Gold Analytical Summary Tables (< 120 MB total)
-- ============================================================================
CREATE TABLE IF NOT EXISTS serving.page_attention_profiles (
    lang                LowCardinality(String),
    page_title          String,
    attention_class     LowCardinality(String), -- short_lived | sustained | recurring | suspected_scraper | baseline
    peak_z_diurnal      Float32,
    peak_growth_ratio   Float32,
    peak_hourly_views   UInt64,
    hours_above_z2      UInt32,
    days_above_z2       UInt32,
    total_excess_views  Float64,
    acf_24h             Float32,
    acf_168h            Float32
)
ENGINE = MergeTree()
ORDER BY (lang, attention_class, peak_z_diurnal);

CREATE TABLE IF NOT EXISTS serving.multilingual_correlations (
    vi_page_title     String,
    en_page_title     String,
    best_lag_hours    Int16,   -- delta_tau* in [-24, +24]
    max_correlation   Float32,
    overlap_hours     UInt32
)
ENGINE = MergeTree()
ORDER BY (max_correlation, vi_page_title);

CREATE TABLE IF NOT EXISTS serving.longtail_distribution (
    lang        LowCardinality(String),
    page_title  String,
    rank        UInt32,
    total_views UInt64,
    cum_share   Float64
)
ENGINE = MergeTree()
ORDER BY (lang, rank);
