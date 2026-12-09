# Wikipedia Attention Observatory (Project 5 — BDSP 2026, IT4931 HUST)

Hệ thống lưu trữ và xử lý dữ liệu lớn phân tán (**Modern Unified Lambda Lakehouse**) triển khai trên cụm **6 VM ARM64 (3 tài khoản Oracle Cloud Always Free trong cùng Home Region Châu Á)** kết nối qua **Tailscale Mesh VPN** và điều phối bằng **K3s Multi-Node Kubernetes**.

Chi tiết kiến trúc, dung lượng, đặc tả toán học và lộ trình 12 tuần xem tại [implementation_plan.md](implementation_plan.md).

## Kiến trúc & Thành phần Chính
- **Hạ tầng & Điều phối (`infra/ansible/`, `infra/k8s/`):** 6 VM `VM.Standard.A1.Flex` (`2 OCPU / 12 GB RAM / 100 GB Boot Volume` mỗi máy), K3s `--vpn-auth=tailscale`, `hostNetwork: true` cho SeaweedFS & Spark Workers, sao lưu `pg_dump` + K3s state 6h/lần sang Account 2 & 3.
- **Lưu trữ Phân tán & Table Format:** **SeaweedFS** (`2 GB` volumes, `-max=30`, cô lập 2 S3 buckets/collections: `s3://bronze` đóng băng `10+4` EC + `ec.balance`, `s3://lakehouse` nhân bản chéo tài khoản `rep=010`) + **Apache Iceberg v2** quản lý bởi **Lakekeeper REST Catalog** (`quay.io/lakekeeper/catalog` ARM64).
- **Xử lý Batch + Streaming (`src/processing/`, `src/streaming/`, `dags/`):**
  - Dùng chung module native JVM `common_transforms.py` (không Python UDF, `try_url_decode` + `GROUP BY` dedup).
  - ETL cuốn chiếu từng ngày (`overwritePartitions`, shuffle `< 1.5 GB`).
  - Spark Structured Streaming chạy dạng K8s `Deployment` (`withWatermark("event_hour", "2 hours")`, `version_ts` đơn điệu), ghi trực tiếp 2 nhánh lũy đẳng vào ClickHouse `ReplacingMergeTree(version_ts)`.
- **OLAP Serving & Dashboard (`sql/clickhouse/`, `dashboards/grafana/`):** ClickHouse 24.8 ARM64 (`< 2 GB` đĩa, đối soát 2 tầng `diff == 0`, Incremental Materialized Views chuẩn bản chất toán học) + Grafana Observatory (`refresh: 2s`) & Prometheus 6-node telemetry.

## Hướng dẫn Chạy Nhanh

### 1. Chạy Unit Tests cục bộ
```bash
python -m unittest discover -s tests/unit -v
```

### 2. Tuần 1 — Dựng mạng Tailscale Direct P2P, Cổng RTT < 10 ms & Sizing 24 File
```bash
# Trên máy điều khiển (sau khi tạo 6 VM OCI và điền infra/ansible/inventory/hosts.ini + vault.yml)
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/01_os_tailscale_and_w1_bench.yml --ask-vault-pass

# Trên vm-1: tải 1 ngày mẫu (24 file), đo sizing Silver & kiểm chứng Wikimedia Pageviews API
python3 src/ingestion/wikimedia_downloader.py --start-date 2024-09-07 --end-date 2024-09-07 --local-only-dir /tmp/w1_raw
python3 src/processing/w1_local_sizing_test.py --input-dir /tmp/w1_raw
python3 src/ingestion/w1_api_bot_check.py --dump-dir /tmp/w1_raw --date 2024-09-07
```

### 3. Tuần 2–3 — Dựng K3s 6-Node & Toàn bộ Nền tảng Lakehouse
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/02_k3s_cluster_and_backups.yml --ask-vault-pass
export KUBECONFIG=$(pwd)/kubeconfig.yaml

# Áp dụng Secrets & Manifests theo hướng dẫn chi tiết tại infra/k8s/README.md
bash ../../infra/k8s/apply-secrets.sh ../../.env
```

### 4. Chạy 6 Bài Thực nghiệm Hệ thống (`experiments/`)
- **Exp 1 (Raw vs Preaggregated cùng Engine):** `python3 experiments/run_exp1_same_engine_matrix.py`
- **Exp 2 (2 Partition Layouts trên 14 ngày, cùng `rep=010`):** `python3 experiments/run_exp2_layouts_14d.py`
- **Exp 3 (Batch Scale-out `1 → 2 → 4` trên 7 ngày):** `bash experiments/run_exp3_scaleout_7d.sh`
- **Exp 4 (Streaming Replay Rate từ buffer LZ4 `07/09`):** `bash experiments/run_exp4_replay_rate.sh`
- **Exp 5A/5B (Kill Executor & Kill Streaming Driver + Đối soát 2 tầng):** `bash experiments/run_exp5_fault_recovery.sh 5B`
- **Exp 6 (Stretch — Late Data & Watermark):** `bash experiments/run_exp6_watermark.sh`
