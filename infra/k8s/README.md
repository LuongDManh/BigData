# Phân hệ 2: Triển khai Kubernetes Manifests trên K3s 6-Node GCP Multi-AZ (v7)

## 1. Nạp Secrets & Thay Username Docker Hub Cá nhân
```bash
cp .env.example .env
# Sửa .env với DOCKERHUB_USER của bạn và mật khẩu mạnh cho Postgres/S3/Lakekeeper/ClickHouse/Grafana/Airflow
source .env

# Thay DOCKER_HUB_USERNAME trong manifests bằng tài khoản Docker Hub cá nhân của bạn:
sed -i "s|DOCKER_HUB_USERNAME|${DOCKERHUB_USER}|g" \
  infra/k8s/catalog-and-orchestration/postgres-lakekeeper-airflow.yaml \
  infra/k8s/compute/spark-cluster.yaml

bash infra/k8s/apply-secrets.sh .env
```

## 2. Build & Push 2 Custom Multi-Arch Images lên Docker Hub (Chạy trên `vm-1`)
```bash
docker login
docker build -t "${DOCKERHUB_USER}/bdsp-airflow-k8s:2.10.4" -f infra/docker/airflow-arm64.Dockerfile .
docker push "${DOCKERHUB_USER}/bdsp-airflow-k8s:2.10.4"

docker build -t "${DOCKERHUB_USER}/bdsp-spark-lakehouse:3.5.3" -f infra/docker/spark-arm64.Dockerfile .
docker push "${DOCKERHUB_USER}/bdsp-spark-lakehouse:3.5.3"
```

## 3. Triển khai Theo Thứ tự Phụ thuộc
```bash
# Bước 1: Dựng PostgreSQL 16 + Lakekeeper + Airflow trên vm-1
kubectl apply -f infra/k8s/catalog-and-orchestration/postgres-lakekeeper-airflow.yaml
kubectl -n bdsp rollout status statefulset/postgres

# Bước 2: SeaweedFS 3-Master (zone-a/b/c) / 6-Volume (4 GB, -max=80 -> 1.92 TB) + Filer/S3 + Init 2 Collections
kubectl apply -f infra/k8s/storage/seaweedfs-cluster.yaml
kubectl -n bdsp wait --for=condition=complete job/seaweedfs-init-collections --timeout=180s

# Bước 3: Xác nhận Lakekeeper Iceberg REST Catalog (:8181/health) & Init Warehouse `lakehouse`
kubectl -n bdsp rollout status deployment/lakekeeper
kubectl -n bdsp wait --for=condition=complete job/lakekeeper-init-warehouse --timeout=180s

# Bước 4: Kafka KRaft (vm-1) + Topic wikimedia.pageviews.raw (8 partitions, LZ4)
kubectl apply -f infra/k8s/messaging/kafka-kraft.yaml
kubectl -n bdsp wait --for=condition=complete job/kafka-init-topics --timeout=180s

# Bước 5: Spark 3.5.3 Cluster (Master + 4 Workers 4c/22G + Batch Runner 4Gi + Streaming Driver 4Gi)
kubectl apply -f infra/k8s/compute/spark-cluster.yaml
kubectl -n bdsp rollout status statefulset/spark-worker

# Bước 6: ClickHouse (vm-2, 16 GB RAM) + Prometheus + 6-Node Exporter + Grafana (:30300, plugin 4.5.0)
kubectl apply -f infra/k8s/serving-and-monitoring/clickhouse-grafana-prometheus.yaml
kubectl -n bdsp rollout status statefulset/clickhouse
kubectl -n bdsp exec -i statefulset/clickhouse -- clickhouse-client \
  --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" --multiquery \
  < sql/clickhouse/01_init_serving_schema.sql
```

## 4. Lưu ý Vận hành Thực nghiệm
- **Exp 3 (Batch Scale-out `1 → 2 → 4` workers):** Tắt Streaming Driver (`kubectl -n bdsp scale deploy spark-streaming-driver --replicas=0`), rồi scale Worker (`kubectl -n bdsp scale sts spark-worker --replicas=1|2|4`).
- **Exp 5B (Kill Streaming Driver):** Khi Streaming Driver đang chạy (`replicas=1`), chạy `kubectl -n bdsp delete pod -l app=spark-streaming-driver --grace-period=0 --force` để K3s tự dựng lại pod và khôi phục từ Checkpoint trên S3.
- **Đóng băng Bronze 1 năm sang EC `10+4` + `ec.balance` chéo 3 Availability Zones:**
  ```bash
  kubectl -n bdsp exec -i deploy/seaweedfs-filer -- weed shell \
    -master=seaweedfs-master-0.bdsp.svc.cluster.local:9333 \
    <<< $'lock\nec.encode -collection=bronze -fullPercent=95 -quietFor=1h\nec.balance -collection=bronze\nunlock'
  ```
