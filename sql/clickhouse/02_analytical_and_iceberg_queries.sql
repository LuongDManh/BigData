-- Reference Analytical Queries (5 Mandatory Analytics) & Exp 1 Same-Engine ClickHouse Iceberg Benchmark
-- ============================================================================

-- Q1: Top 20 Pages by Total Views in Window (Unified Batch + Stream)
SELECT
    lang,
    page_title,
    sum(total_views) AS views,
    max(burst_score) AS peak_z
FROM serving.v_unified_pageviews_filtered
WHERE event_hour >= '2024-09-01 00:00:00' AND event_hour <= '2024-09-07 23:00:00'
GROUP BY lang, page_title
ORDER BY lang, views DESC
LIMIT 20 BY lang;

-- Q2: 24-Hour Diurnal Traffic & Mobile/Desktop Share Comparison (en vs vi)
SELECT
    lang,
    toHour(event_hour) AS hour_utc,
    round(avgIf(total_views, access_type = 'desktop')) AS avg_desktop,
    round(avgIf(total_views, access_type = 'mobile'))  AS avg_mobile,
    round(sumIf(total_views, access_type = 'mobile') / sum(total_views) * 100, 2) AS mobile_pct
FROM serving.v_unified_project_traffic_hourly
GROUP BY lang, hour_utc
ORDER BY lang, hour_utc;

-- Q3: Historical Attention Class Breakdown (Short-lived vs Sustained vs Recurring)
SELECT
    lang,
    attention_class,
    count() AS page_count,
    round(avg(peak_z_diurnal), 2) AS avg_peak_z,
    round(avg(hours_above_z2), 1) AS avg_burst_hours
FROM serving.page_attention_profiles
WHERE attention_class != 'baseline'
GROUP BY lang, attention_class
ORDER BY lang, page_count DESC;

-- Q4: Two-Level Exact Ground-Truth Reconciliation Check over [T_min, T_replayed_max]
SELECT
    'tier1_project_traffic' AS level,
    lang,
    sum(total_views) AS unified_total_views
FROM serving.v_unified_project_traffic_hourly
WHERE event_hour >= '2024-09-06 00:00:00' AND event_hour <= '2024-09-07 23:00:00'
GROUP BY lang
UNION ALL
SELECT
    'tier2_filtered_pages' AS level,
    lang,
    sum(total_views) AS unified_total_views
FROM serving.v_unified_pageviews_filtered
WHERE event_hour >= '2024-09-06 00:00:00' AND event_hour <= '2024-09-07 23:00:00'
GROUP BY lang;

-- Q5: Exp 1 Fallback — Direct ClickHouse Raw Iceberg Scan via icebergS3()
-- (Pass exact active table root or metadata path retrieved from Lakekeeper REST API)
-- Example:
-- SELECT lang, toDate(event_hour) AS d, sum(view_count) AS views
-- FROM icebergS3(
--     'http://seaweedfs-s3.bdsp.svc.cluster.local:8333/lakehouse/silver/pageviews_hourly/',
--     '${S3_ACCESS_KEY}',
--     '${S3_SECRET_KEY}'
-- )
-- WHERE event_hour >= '2024-09-01 00:00:00' AND event_hour <= '2024-09-07 23:00:00'
-- GROUP BY lang, d
-- ORDER BY lang, d;
