#!/usr/bin/env bash
# Loads git-ignored .env and creates/updates the Kubernetes Secret `bdsp-secrets` in namespace `bdsp`.
set -euo pipefail

ENV_FILE="${1:-.env}"
if [ ! -f "${ENV_FILE}" ]; then
  echo "ERROR: ${ENV_FILE} not found. Copy .env.example to .env and fill in strong passwords." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

kubectl create namespace bdsp --dry-run=client -o yaml | kubectl apply -f -

kubectl -n bdsp create secret generic bdsp-secrets \
  --from-literal=POSTGRES_USER="${POSTGRES_SUPERUSER}" \
  --from-literal=POSTGRES_PASSWORD="${POSTGRES_SUPERUSER_PASSWORD}" \
  --from-literal=S3_ACCESS_KEY="${S3_ACCESS_KEY}" \
  --from-literal=S3_SECRET_KEY="${S3_SECRET_KEY}" \
  --from-literal=LAKEKEEPER_PG_ENCRYPTION_KEY="${LAKEKEEPER_PG_ENCRYPTION_KEY}" \
  --from-literal=CLICKHOUSE_USER="${CLICKHOUSE_USER}" \
  --from-literal=CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD}" \
  --from-literal=GRAFANA_ADMIN_USER="${GRAFANA_ADMIN_USER}" \
  --from-literal=GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD}" \
  --from-literal=AIRFLOW_ADMIN_PASSWORD="${AIRFLOW_ADMIN_PASSWORD}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "OK: Applied bdsp-secrets to namespace bdsp."
