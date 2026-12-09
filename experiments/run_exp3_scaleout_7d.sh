#!/usr/bin/env bash
# Exp 3: Batch Scale-Out Benchmark (1 -> 2 -> 4 Workers) on standardized 7-day slice (v5).
# - Stops Spark Streaming Driver during test to avoid vm-1 resource contention.
# - Runs 3 repetitions per worker count on 2024-09-01..2024-09-07 (~8.4 GB Bronze / ~480M rows)
#   and outputs raw timings for Median & IQR analysis.
set -euo pipefail

OUT_CSV="${1:-experiments/results/exp3_batch_scaleout.csv}"
REPEATS="${2:-3}"
mkdir -p "$(dirname "${OUT_CSV}")"

echo "Stopping Spark Streaming Driver for clean Batch benchmark..."
kubectl -n bdsp scale deployment spark-streaming-driver --replicas=0
kubectl -n bdsp wait --for=delete pod -l app=spark-streaming-driver --timeout=60s || true

echo "workers,run_id,start_date,end_date,wall_seconds" > "${OUT_CSV}"

for WORKERS in 1 2 4; do
  echo "=== Scaling Spark Workers -> ${WORKERS} ==="
  kubectl -n bdsp scale statefulset spark-worker --replicas="${WORKERS}"
  kubectl -n bdsp rollout status statefulset/spark-worker --timeout=120s
  sleep 10

  for RUN in $(seq 1 "${REPEATS}"); do
    T0=$(date +%s)
    kubectl -n bdsp exec deploy/spark-master -- /opt/spark/bin/spark-submit \
      --master spark://spark-master.bdsp.svc.cluster.local:7077 \
      --driver-memory 1024m \
      --executor-memory 5g \
      --executor-cores 2 \
      --total-executor-cores $((WORKERS * 2)) \
      /opt/bdsp/src/processing/batch_bronze_to_silver_daily.py \
      --start-date 2024-09-01 \
      --end-date 2024-09-07 \
      --table lakehouse.silver.exp3_scaleout_scratch
    T1=$(date +%s)
    ELAPSED=$((T1 - T0))
    echo "${WORKERS},${RUN},2024-09-01,2024-09-07,${ELAPSED}" | tee -a "${OUT_CSV}"
  done
done

echo "Done! Exp 3 raw timings saved to ${OUT_CSV}. Compute Median, IQR, Speedup S_p and Efficiency E_p."
