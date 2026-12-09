#!/usr/bin/env bash
# Exp 4: Streaming Replay Rate Benchmark on 24h Yagi Peak LZ4 Buffer (2024-09-07)
# Run on vm-2 (or via SSH to vm-2) while Spark Streaming Driver is active (replicas=1) and Batch DAG is paused.
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-100.64.0.1:9092}"
BUFFER_DIR="${BUFFER_DIR:-/data/replay}"
OUT_LOG="${1:-experiments/results/exp4_replay_rate.log}"
mkdir -p "$(dirname "${OUT_LOG}")"

echo "Ensuring Streaming Driver is running on 4 workers..."
kubectl -n bdsp scale statefulset spark-worker --replicas=4
kubectl -n bdsp scale deployment spark-streaming-driver --replicas=1
kubectl -n bdsp rollout status deployment/spark-streaming-driver --timeout=120s

for SPEEDUP in 30 90 180 360 0; do
  echo "=== Exp 4 Run: speedup=${SPEEDUP} (0=max-throughput) ===" | tee -a "${OUT_LOG}"
  python3 src/streaming/kafka_replay_producer.py \
    --bootstrap-servers "${BOOTSTRAP}" \
    --date 2024-09-07 \
    --buffer-dir "${BUFFER_DIR}" \
    --workers 4 \
    --speedup "${SPEEDUP}" 2>&1 | tee -a "${OUT_LOG}"
  sleep 15
done
