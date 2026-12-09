#!/usr/bin/env bash
# Exp 6 (Stretch Goal): Late Data & Event-Time Watermark Verification
# Injects 1 record lagged by 1h (within 2h watermark) and 1 record lagged by 4h (outside 2h watermark),
# then queries ClickHouse to verify 1h-late record appears and 4h-late record was dropped.
set -euo pipefail

REF_HOUR="${1:-2024-09-07 18:00:00}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-100.64.0.1:9092}"

python3 src/streaming/kafka_replay_producer.py \
  --bootstrap-servers "${BOOTSTRAP}" \
  --inject-late-data "${REF_HOUR}"

echo "Waiting 25s for micro-batch trigger to process late events..."
sleep 25

kubectl -n bdsp exec statefulset/clickhouse -- clickhouse-client --query \
  "SELECT event_hour, page_title, argMax(total_views, version_ts) AS views
   FROM serving.speed_pageviews_filtered
   WHERE page_title LIKE 'BDSP_LateData_%'
   GROUP BY event_hour, page_title
   ORDER BY event_hour"
