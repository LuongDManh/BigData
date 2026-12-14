#!/usr/bin/env bash
# Exp 3: Batch Scale-Out Benchmark (1 -> 2 -> 4 Workers) on standardized 7-day slice (v5).
# - Stops Spark Streaming Driver during test to avoid vm-1 resource contention.
# - Submits via dedicated `deploy/spark-batch-runner` (1.28Gi RAM, /opt/bdsp + env vars mounted).
# - Drops temporary scratch table after measurement.
set -euo pipefail

OUT_CSV="${1:-experiments/results/exp3_batch_scaleout.csv}"
REPEATS="${2:-3}"
START_DATE="${3:-2024-09-01}"
END_DATE="${4:-2024-09-07}"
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
    kubectl -n bdsp exec deploy/spark-batch-runner -- /opt/spark/bin/spark-submit \
      --master spark://spark-master.bdsp.svc.cluster.local:7077 \
      --conf spark.driver.host=spark-master.bdsp.svc.cluster.local \
      --conf spark.driver.bindAddress=0.0.0.0 \
      --driver-memory 2g \
      --executor-memory 10g \
      --executor-cores 2 \
      --total-executor-cores $((WORKERS * 2)) \
      --conf spark.sql.shuffle.partitions=16 \
      /opt/bdsp/src/processing/batch_bronze_to_silver_daily.py \
      --start-date "${START_DATE}" \
      --end-date "${END_DATE}" \
      --batch-days 7 \
      --table lakehouse.silver.exp3_scaleout_scratch
    T1=$(date +%s)
    ELAPSED=$((T1 - T0))
    echo "${WORKERS},${RUN},${START_DATE},${END_DATE},${ELAPSED}" | tee -a "${OUT_CSV}"
  done
done

echo "Cleaning up temporary table lakehouse.silver.exp3_scaleout_scratch..."
kubectl -n bdsp exec deploy/spark-batch-runner -- python3 -c \
  "from src.processing.spark_session_factory import build_lakehouse_spark; s = build_lakehouse_spark('Exp3-Cleanup'); s.sql('DROP TABLE IF EXISTS lakehouse.silver.exp3_scaleout_scratch'); s.stop()" || true

echo "Done! Exp 3 raw timings saved to ${OUT_CSV}. Summary (Median, IQR, Speedup, Efficiency):"
python3 - "${OUT_CSV}" <<'PY'
import csv, statistics, sys
from collections import defaultdict
by_w = defaultdict(list)
with open(sys.argv[1], encoding="utf-8") as f:
    for r in csv.DictReader(f):
        by_w[int(r["workers"])].append(float(r["wall_seconds"]))
t1 = statistics.median(by_w[1]) if 1 in by_w else 0.0
print("workers | median_s | iqr_s | speedup_Sp | efficiency_Ep")
for w in sorted(by_w):
    vals = sorted(by_w[w])
    med = statistics.median(vals)
    q = statistics.quantiles(vals, n=4) if len(vals) >= 4 else [vals[0], med, vals[-1]]
    iqr = q[2] - q[0]
    sp = (t1 / med) if (t1 > 0 and med > 0) else 0.0
    ep = sp / w if w > 0 else 0.0
    print(f"{w:7d} | {med:8.2f} | {iqr:5.2f} | {sp:10.2f} | {ep:13.2f}")
PY
