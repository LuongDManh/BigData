# Wikipedia Attention Observatory (Project 5 — BDSP 2026, IT4931 HUST)

Hệ thống lưu trữ và xử lý dữ liệu lớn phân tán (**Modern Unified Lambda Lakehouse — 1-Year Scale**) triển khai trên cụm **6 VM `e2-highmem-4` (`x86_64`, tổng `24 vCPU / 192 GB RAM` + `2.1 TB SSD`)** trải trên **3 Availability Zones (`us-central1-a/b/c`)** trong cùng **1 Google Cloud (GCP) VPC** và điều phối bằng **K3s Multi-Node Kubernetes**.

Chi tiết kiến trúc, chứng minh dung lượng 1 năm (`366 ngày: 16/09/2023 – 15/09/2024`), đặc tả toán học và lộ trình thi công xem tại [implementation_plan.md](implementation_plan.md).

## Kiến trúc & Thành phần Chính
- **Hạ tầng Multi-AZ trên GCP (`infra/ansible/`, `infra/k8s/`, `infra/docker/`):** 6 VM `e2-highmem-4` (`4 vCPU / 32 GB RAM / 380 GB pd-balanced SSD` mỗi máy) giao tiếp trực tiếp qua mạng riêng GCP VPC (`10 Gbps`, không cần Tailscale), K3s `v1.31.4+k3s1`, phân phối 2 custom images qua **Docker Hub**, sao lưu `pg_dumpall` + K3s state 6h/lần chéo Availability Zone (`zone-a → zone-b & zone-c`).
- **Lưu trữ Phân tán 1.92 TB & Table Format:** **SeaweedFS 3.79** (`4 GB` volumes, `-max=80`, cô lập 2 S3 buckets/collections: `s3://bronze` đóng băng `10+4` EC + `ec.balance` lưu `~443 GB` raw 1 năm, `s3://lakehouse` nhân bản chéo AZ `rep=010` lưu `~286 GB` Silver + Gold) + **Apache Iceberg 1.7.1 (Format v2)** quản lý bởi **Lakekeeper REST Catalog v0.7.3**.
- **Nạp Phân mảnh 6-IP & Xử lý Batch + Streaming (`src/ingestion/`, `src/processing/`, `src/streaming/`, `dags/`):**
  - Tải song song trọn 1 năm (`8.784` file `.gz`) từ 6 địa chỉ IP public của 6 VM (`--num-shards 6 --workers 2`, tuân thủ giới hạn `<= 3 connections/IP` của Wikimedia, không lỗi `503`).
  - Dùng chung module native JVM `common_transforms.py` (0 Python UDF, `url_decode` an toàn với `%` dị dạng + bảo toàn `+` + `GROUP BY` dedup).
  - Spark Structured Streaming chạy dạng K8s `Deployment` (`withWatermark("event_hour", "2 hours")`, `version_ts` đơn điệu), ghi trực tiếp 2 nhánh lũy đẳng vào ClickHouse `ReplacingMergeTree(version_ts)`.
- **OLAP Serving & Dashboard (`sql/clickhouse/`, `dashboards/grafana/`):** ClickHouse 24.8 (`16 GB` RAM, phân vùng ngày `toYYYYMMDD`, đối soát 2 tầng `diff == 0`, Incremental Materialized Views chuẩn toán học) + Grafana 11.3 (`grafana-clickhouse-datasource 4.5.0`, `refresh: 2s`) & Prometheus 6-node telemetry.

## Hướng dẫn Triển khai Nhanh trên GCP

### 1. Chạy Unit Tests cục bộ
```bash
python -m unittest discover -s tests/unit -v
```

### 2. Dựng Cụm K3s 6-Node Multi-AZ trên GCP VPC
```bash
# Sau khi tạo 6 VM e2-highmem-4 (us-central1-a/b/c) và điền infra/ansible/inventory/hosts.ini + vault.yml:
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/01_os_tailscale_and_w1_bench.yml --ask-vault-pass
ansible-playbook -i inventory/hosts.ini playbooks/02_k3s_cluster_and_backups.yml --ask-vault-pass
export KUBECONFIG=$(pwd)/kubeconfig.yaml

# Build & push 2 custom images lên Docker Hub cá nhân và triển khai K8s manifests theo infra/k8s/README.md:
bash ../../infra/k8s/apply-secrets.sh ../../.env
```

### 3. Nạp Song song 1 Năm (`16/09/2023 – 15/09/2024`) Từ 6 VM & Chạy ETL
```bash
# Trên mỗi máy vm-1..vm-6 (tương ứng SHARD_IDX = 0..5), chạy 2 luồng/IP:
python3 /opt/bdsp/src/ingestion/wikimedia_downloader.py \
  --start-date 2023-09-16 --end-date 2024-09-15 \
  --num-shards 6 --shard-index ${SHARD_IDX} --workers 2

# Chạy ETL Bronze -> Silver 366 ngày theo lô 7 ngày & tính Gold + đẩy ClickHouse (< cutoff_T = 2024-09-07):
kubectl -n bdsp exec deploy/spark-batch-runner -- /opt/spark/bin/spark-submit \
  --master spark://spark-master.bdsp.svc.cluster.local:7077 \
  --driver-memory 3g --executor-memory 20g --executor-cores 4 \
  /opt/bdsp/src/processing/batch_bronze_to_silver_daily.py \
  --start-date 2023-09-16 --end-date 2024-09-15 --batch-days 7

kubectl -n bdsp exec deploy/spark-batch-runner -- /opt/spark/bin/spark-submit \
  --master spark://spark-master.bdsp.svc.cluster.local:7077 \
  --driver-memory 3g --executor-memory 20g --executor-cores 4 \
  /opt/bdsp/src/processing/batch_silver_to_gold.py --cutoff-ts "2024-09-07 00:00:00"
```

### 4. Chạy 6 Bài Thực nghiệm Hệ thống (`experiments/`)
- **Exp 1 (Raw vs Preaggregated cùng Engine — 7 ngày & Toàn kỳ 1 năm):** `python3 experiments/run_exp1_same_engine_matrix.py` (thêm `--start-date 2023-09-16 --end-date 2024-09-15` cho lượt đo 1 năm)
- **Exp 2 (2 Partition Layouts trên 14 ngày, cùng `rep=010`, pruning `event_hour`):** `python3 experiments/run_exp2_layouts_14d.py`
- **Exp 3 (Batch Scale-out `1 → 2 → 4` workers trên 7 ngày):** `bash experiments/run_exp3_scaleout_7d.sh`
- **Exp 4 (Streaming Replay Rate từ buffer LZ4 `07/09`):** `bash experiments/run_exp4_replay_rate.sh`
- **Exp 5A/5B (Kill Worker & Kill Streaming Driver + Đối soát 2 tầng `diff == 0`):** `bash experiments/run_exp5_fault_recovery.sh 5B`
- **Exp 6 (Stretch — Late Data & Watermark):** `bash experiments/run_exp6_watermark.sh`
