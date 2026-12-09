# Phân hệ 2: Thứ tự Triển khai Kubernetes Manifests trên K3s 6-Node ARM64

## 1. Nạp Secrets từ `.env` (Không lưu mật khẩu trong Git)
```bash
cp .env.example .env
# Sửa .env với mật khẩu mạnh & khóa S3/Lakekeeper
bash infra/k8s/apply-secrets.sh .env
```

## 2. Triển khai Theo Thứ tự Phụ thuộc (Tuần 3)
```bash
# Bước 1: Build custom Airflow image (kubectl + boto3) & dựng Postgres + Lakekeeper + Airflow (vm-1)
docker build --platform linux/arm64 -t bdsp/airflow-k8s:2.10.4-arm64 -f infra/docker/airflow-arm64.Dockerfile .
kubectl apply -f infra/k8s/catalog-and-orchestration/postgres-lakekeeper-airflow.yaml
kubectl -n bdsp rollout status statefulset/postgres

# Bước 2: SeaweedFS 3-Master (pinned acc1/acc2/acc3) / 6-Volume (2 GB, -max=30) + Filer/S3 + Init 2 Collections
kubectl apply -f infra/k8s/storage/seaweedfs-cluster.yaml
kubectl -n bdsp wait --for=condition=complete job/seaweedfs-init-collections --timeout=180s

# Bước 3: Kiểm tra Lakekeeper Iceberg REST Catalog (:8181/health) & Init Warehouse `lakehouse`
kubectl -n bdsp rollout status deployment/lakekeeper
kubectl -n bdsp wait --for=condition=complete job/lakekeeper-init-warehouse --timeout=120s

# Bước 4: Kafka KRaft (vm-1) + Topic wikimedia.pageviews.raw (8 partitions, LZ4)
kubectl apply -f infra/k8s/messaging/kafka-kraft.yaml
kubectl -n bdsp wait --for=condition=complete job/kafka-init-topics --timeout=180s

# Bước 5: Build & import custom ARM64 Spark image (hoặc push lên registry riêng), rồi dựng Spark Cluster
docker build --platform linux/arm64 -t bdsp/spark-lakehouse:3.5.3-arm64 -f infra/docker/spark-arm64.Dockerfile .
kubectl apply -f infra/k8s/compute/spark-cluster.yaml

# Bước 6: ClickHouse (vm-2, 5 GB RAM) + Prometheus + 6-Node Exporter + Grafana (:30300)
kubectl apply -f infra/k8s/serving-and-monitoring/clickhouse-grafana-prometheus.yaml
```

## 3. Lưu ý Vận hành Thực nghiệm
- **Exp 3 (Batch Scale-out `1 → 2 → 4`):** Tắt Streaming Driver (`kubectl -n bdsp scale deploy spark-streaming-driver --replicas=0`), rồi scale Worker (`kubectl -n bdsp scale sts spark-worker --replicas=1|2|4`).
- **Exp 5B (Kill Streaming Driver):** Khi Streaming Driver đang chạy (`replicas=1`), chạy `kubectl -n bdsp delete pod -l app=spark-streaming-driver --grace-period=0 --force` để K3s tự dựng lại pod và khôi phục từ Checkpoint trên S3.
- **Đóng băng Bronze sang EC `10+4` + `ec.balance`:**
  ```bash
  kubectl -n bdsp exec -it deploy/seaweedfs-filer -- weed shell \
    -master=seaweedfs-master-0.seaweedfs-master-hl.bdsp.svc.cluster.local:9333 \
    <<< $'ec.encode -collection=bronze -fullPercent=95 -quietFor=1h\nec.balance -collection=bronze'
  ```
