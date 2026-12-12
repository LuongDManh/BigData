#!/usr/bin/env bash
# Exp 6 (Stretch Goal): Late Data & Event-Time Watermark Verification
set -euo pipefail

REF_HOUR="${1:-2024-09-07 18:00:00}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-10.128.0.11:9092}"
CH_USER="${CLICKHOUSE_USER:-bdsp_admin}"
CH_PASS="${CLICKHOUSE_PASSWORD:-}"

python3 src/streaming/kafka_replay_producer.py \
  --bootstrap-servers "${BOOTSTRAP}" \
  --inject-late-data "${REF_HOUR}"

echo "Waiting 25s for micro-batch trigger to process late events..."
sleep 25

kubectl -n bdsp exec statefulset/clickhouse -- clickhouse-client \
  --user "${CH_USER}" \
  --password "${CH_PASS}" \
  --query "SELECT event_hour, page_title, argMax(total_views, version_ts) AS views
           FROM serving.speed_pageviews_filtered
           WHERE page_title LIKE 'BDSP_LateData_%'
           GROUP BY event_hour, page_title
           ORDER BY event_hour"
