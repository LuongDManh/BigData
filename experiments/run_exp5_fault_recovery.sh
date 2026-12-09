#!/usr/bin/env bash
# Exp 5A (Executor Kill -> Task Retry) & Exp 5B (Streaming Driver Kill -> Checkpoint Recovery)
# Aligned with implementation_plan.md v5: verifies BOTH Tier-1 and Tier-2 reconciliation == 0!
set -euo pipefail

MODE="${1:-5B}" # Pass 5A or 5B
echo "=== Running Fault Tolerance Experiment: Exp ${MODE} ==="

if [ "${MODE}" = "5A" ]; then
  echo "[Exp 5A] Force-killing spark-worker-1 mid-stream to observe Spark task retry..."
  T_KILL=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  kubectl -n bdsp delete pod spark-worker-1 --grace-period=0 --force
  kubectl -n bdsp rollout status statefulset/spark-worker --timeout=120s
  T_RECOVER=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  echo "[Exp 5A] Worker kill=${T_KILL} recovered=${T_RECOVER}"
elif [ "${MODE}" = "5B" ]; then
  echo "[Exp 5B] Force-killing Streaming Driver Pod to test S3 Checkpoint & Kafka Offset recovery..."
  DRIVER_POD=$(kubectl -n bdsp get pod -l app=spark-streaming-driver -o jsonpath='{.items[0].metadata.name}')
  T_KILL=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  kubectl -n bdsp delete pod "${DRIVER_POD}" --grace-period=0 --force
  kubectl -n bdsp rollout status deployment/spark-streaming-driver --timeout=180s
  NEW_POD=$(kubectl -n bdsp get pod -l app=spark-streaming-driver -o jsonpath='{.items[0].metadata.name}')
  T_RECOVER=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  echo "[Exp 5B] Driver ${DRIVER_POD} killed=${T_KILL} -> New pod ${NEW_POD} ready=${T_RECOVER}"
  echo "[Exp 5B] Checking new Driver logs for Checkpoint offset restoration..."
  kubectl -n bdsp logs "${NEW_POD}" --tail=50 | grep -iE "checkpoint|offset|batch|version_ts" || true
else
  echo "Usage: $0 [5A|5B]" >&2
  exit 1
fi

echo "After replay of 2024-09-07 finishes, run:"
echo "  python3 tests/integration/verify_two_level_reconciliation.py --start '2024-09-06 00:00:00' --cutoff '2024-09-07 00:00:00' --end '2024-09-07 23:00:00'"
