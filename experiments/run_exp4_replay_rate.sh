#!/usr/bin/env bash
# Exp 4: Streaming Replay Rate Benchmark on 24h Yagi Peak LZ4 Buffer (2024-09-07)
# Run from control host with kubeconfig & SSH access to vm-2 (or directly on vm-2 with KUBECONFIG set).
# Resets Kafka topic, S3 checkpoints, and ClickHouse speed tables between speedup tiers so repeated
# runs never inflate counts in the state store or corrupt Exp 5B reconciliation!
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-10.128.0.11:9092}"
BUFFER_DIR="${BUFFER_DIR:-/data/replay}"
CH_USER="${CLICKHOUSE_USER:-bdsp_admin}"
CH_PASS="${CLICKHOUSE_PASSWORD:-}"
OUT_LOG="${1:-experiments/results/exp4_replay_rate.log}"
mkdir -p "$(dirname "${OUT_LOG}")"

reset_speed_state() {
  echo "[Reset] Stopping Streaming Driver & resetting Kafka topic + ClickHouse speed tables..."
  kubectl -n bdsp scale deployment spark-streaming-driver --replicas=0
  kubectl -n bdsp wait --for=delete pod -l app=spark-streaming-driver --timeout=60s || true

  kubectl -n bdsp exec statefulset/kafka -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --delete --topic wikimedia.pageviews.raw || true
  sleep 3
  kubectl -n bdsp exec statefulset/kafka -- /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic wikimedia.pageviews.raw --partitions 8 --replication-factor 1 \
    --config compression.type=lz4 --config retention.bytes=1073741824

  kubectl -n bdsp exec -i deploy/seaweedfs-filer -- weed shell \
    -master=seaweedfs-master-0.bdsp.svc.cluster.local:9333 \
    <<< $'fs.rm -rf /buckets/lakehouse/checkpoints/speed_pageviews' || true

  kubectl -n bdsp exec statefulset/clickhouse -- clickhouse-client --user "${CH_USER}" --password "${CH_PASS}" \
    --multiquery --query "TRUNCATE TABLE serving.speed_project_traffic_hourly; TRUNCATE TABLE serving.speed_pageviews_filtered; TRUNCATE TABLE serving.speed_hourly_idempotent_stats;"

  kubectl -n bdsp scale statefulset spark-worker --replicas=4
  kubectl -n bdsp scale deployment spark-streaming-driver --replicas=1
  kubectl -n bdsp rollout status deployment/spark-streaming-driver --timeout=120s
}

for SPEEDUP in 60 120 240 360 0; do
  reset_speed_state
  echo "=== Exp 4 Run: speedup=${SPEEDUP} (0=max-throughput) ===" | tee -a "${OUT_LOG}"
  python3 src/streaming/kafka_replay_producer.py \
    --bootstrap-servers "${BOOTSTRAP}" \
    --date 2024-09-07 \
    --buffer-dir "${BUFFER_DIR}" \
    --workers 4 \
    --speedup "${SPEEDUP}" 2>&1 | tee -a "${OUT_LOG}"

  echo "--- Kafka End Offsets & Spark Structured Streaming Progress Metrics ---" | tee -a "${OUT_LOG}"
  kubectl -n bdsp exec statefulset/kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic wikimedia.pageviews.raw 2>&1 | tee -a "${OUT_LOG}" || true
  kubectl -n bdsp logs deploy/spark-streaming-driver --tail=40 | grep -iE "Batch|inputRowsPerSecond|processedRowsPerSecond|triggerExecution" | tee -a "${OUT_LOG}" || true
  sleep 10
done
