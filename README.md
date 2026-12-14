# Wikipedia Attention Observatory — Nhóm 13 (IT4931, HUST 2026)

Hệ thống lưu trữ và xử lý dữ liệu lớn phân tán theo kiến trúc **Unified Lambda Lakehouse** cho **Đề tài số 5 (Project 5 — BDSP 2026, Học phần IT4931 – Lưu trữ và xử lý dữ liệu lớn, Mã lớp 175681)**.

- **Thành viên Nhóm 13:**
  - **Nguyễn Tuấn Nghĩa** (`20235179`) — `Nghia.NT235179@sis.hust.edu.vn`
  - **Lương Đức Mạnh** (`20235152`) — `Manh.LD235152@sis.hust.edu.vn`
  - **Trần Huy Dương** (`20230025`) — `Duong.TH230025@sis.hust.edu.vn`
- **Báo cáo & Slide:** Thư mục [`report/`](report/) (`Nhóm_13.pdf`, `Slide_Nhom_13.pptx`, mã nguồn LaTeX `main.tex`).
- **Kết quả thực nghiệm gốc:** Thư mục [`experiments/results/`](experiments/results/) (20 tệp log, CSV, JSON của `Exp 1` – `Exp 6` và `W1`).

---

## 1. Kiến trúc & Ngăn xếp công nghệ triển khai thực tế

Hệ thống được triển khai trên cụm **6 máy ảo `e2-highmem-2`** thuộc **Google Cloud Platform (GCP)** vùng `us-central1` trải đều qua **3 Availability Zones (`us-central1-a/b/c`)** trong cùng một VPC nội bộ (`10 Gbps`, `< 0,5 ms` RTT), đáp ứng đầy đủ giới hạn hạn ngạch tài khoản Free Trial (`CPUS_ALL_REGIONS = 12 vCPUs`, `2.048 GB pd-standard`):

- **Hạ tầng cụm (`infra/ansible/`, `infra/k8s/`, `infra/docker/`):**
  - **6 VM `e2-highmem-2`** (`2 vCPU / 16 GB RAM / 340 GB pd-standard` mỗi máy $\Rightarrow$ tổng **12 vCPU, 96 GB RAM, 2.040 GB đĩa**), điều phối bằng **K3s Multi-Node Kubernetes**.
  - `vm-1..3` gắn IP tĩnh công cộng; `vm-4..6` dùng mạng riêng ra Internet qua **Cloud NAT** (tổng 4 IP ra ngoài giúp tải song song Wikimedia không bị giới hạn kết nối).
  - Chia sẻ phân vùng **NFS POSIX (`/data/checkpoints`)** từ `vm-1` sang `vm-3..6` cho WAL/checkpoint của Spark Structured Streaming.
- **Lưu trữ phân tán & Định dạng bảng mở:**
  - **SeaweedFS `3.85`** (6 Volume Servers đặt nhãn `-rack=zone-a/b/c`, `4 GB` volumes):
    - `s3://bronze`: lưu trữ bất biến tệp `.gz` gốc, mã hóa xóa **Reed-Solomon Erasure Coding `10+4`** (hệ số `1,4×`, kiểm chứng khớp `100%` MD5).
    - `s3://lakehouse`: bảng Silver/Gold nhân bản nhận biết Zone **`rep=010`** (`2,0×` trên 2 AZ khác nhau).
  - **Apache Parquet + Apache Iceberg `1.7.1` (Format v2)** quản lý bởi **Lakekeeper REST Catalog `v0.15.1`** (viết bằng Rust, `< 80 MB` RAM, backend **PostgreSQL 16**).
- **Xử lý Lô, Luồng & Điều phối (`src/ingestion/`, `src/processing/`, `src/streaming/`, `dags/`):**
  - **Unified Logic (`src/processing/common_transforms.py`):** Cả Spark Batch và Spark Structured Streaming dùng chung 100% biểu thức JVM Catalyst/Tungsten (0 Python UDF), bảo toàn dấu `+` khi giải mã URL (giữ nguyên `C++`) và khử trùng lặp sau giải mã.
  - **Apache Kafka `3.8.1` (KRaft mode, 8 partitions, nén LZ4)** + **Apache Spark `3.5.3` Structured Streaming** (`withWatermark("event_hour", "2 hours")`, `outputMode("update")`, 2 truy vấn trạng thái độc lập ghi lũy đẳng với `version_ts = (run_epoch_sec << 20) + batch_id`).
  - **Apache Airflow `2.10.4`:** Điều phối DAG lô hàng ngày (`Bronze -> Silver overwritePartitions -> EC Seal -> Snapshot Expire`), tách biệt hoàn toàn khỏi luồng Streaming.
- **Tầng phục vụ OLAP & Trực quan hóa (`sql/clickhouse/`, `dashboards/grafana/`):**
  - **ClickHouse `24.8`:** Lưu nhánh Batch (`< cutoff_T`) bằng `MergeTree` + Incremental Materialized View (`mv_batch_daily_page_rollup`), lưu nhánh Speed (`>= cutoff_T`) bằng `ReplacingMergeTree(version_ts)`, hợp nhất không đếm trùng qua `v_unified_*` (`argMax`).
  - **Grafana `11.3`** (`NodePort :30300`): 8 panel tương tác độ trễ `< 50 ms`.

---

## 2. Dữ liệu thực nghiệm & Khả năng mở rộng 1 năm

- **Cửa sổ thực nghiệm thực tế:** **60 ngày liên tục (`2024-07-18 00:00 UTC` – `2024-09-15 23:00 UTC`, 1.440 tệp `.gz`)**, mốc cắt Lambda `cutoff_T = 2024-09-07 00:00:00 UTC`, dung lượng thô ~**73 GB** (>3,2 tỷ dòng mục tiêu, >14,7 tỷ lượt xem trên `en`, `en.m`, `vi`, `vi.m`), bao phủ các sự kiện *CrowdStrike*, *Quốc tang Tổng Bí thư Nguyễn Phú Trọng*, *Thế vận hội Paris 2024*, *Siêu bão Yagi* và *Cầu Phong Châu*.
- **Khả năng mở rộng lên 1 năm (366 ngày, ~450 GB thô):** Toàn bộ phân vùng Iceberg (`days(event_hour), lang`) và sàn giờ hoạt động cho lưới Dense ACF (`min_recurring_active_hours()`) đã được tham số hóa tự động; với EC `10+4` (`450 × 1,4 = 630 GB`) + Silver/Gold `rep=010` (~560 GB), toàn bộ 1 năm nằm gọn trong tổng dung lượng `2.040 GB` của cụm 6 máy hiện tại.

---

## 3. Hướng dẫn tái dựng hệ thống từ đầu

### Bước 1: Kiểm thử đơn vị cục bộ
```bash
python -m unittest discover -s tests/unit -v
```

### Bước 2: Khởi tạo 6 máy ảo GCP Multi-AZ & cài đặt K3s bằng Ansible
1. Tạo 6 máy `e2-highmem-2` (Ubuntu 24.04 LTS, đĩa `340 GB pd-standard`) trải đều trên `us-central1-a/b/c` (`vm-1..3` có External IP, `vm-4..6` không External IP đi qua Cloud NAT).
2. Sao chép `.env.example` thành `.env`, điền mật khẩu nội bộ và cấu hình `infra/ansible/inventory/hosts.ini`:
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/01_os_tailscale_and_w1_bench.yml
ansible-playbook -i inventory/hosts.ini playbooks/02_k3s_cluster_and_backups.yml
ansible-playbook -i inventory/hosts.ini playbooks/verify_cluster_health.yml
```

### Bước 3: Triển khai toàn bộ dịch vụ lên K3s (`namespace: bdsp`)
```bash
bash infra/k8s/apply-secrets.sh .env
kubectl apply -f infra/k8s/
```

### Bước 4: Tải dữ liệu Wikimedia vào Bronze, niêm phong EC `10+4` và chạy Batch ETL
```bash
# 1. Tải song song 60 ngày (1.440 tệp) từ 4 luồng IP và đối chiếu MD5
python3 src/ingestion/wikimedia_downloader.py \
  --start-date 2024-07-18 --end-date 2024-09-15 \
  --num-shards 4 --shard-index ${SHARD_IDX} --workers 2

# 2. Chạy Spark Batch Bronze -> Silver (60 ngày) & Silver -> 6 bảng Gold + Export ClickHouse (< cutoff_T)
kubectl -n bdsp exec deploy/spark-batch-runner -- /opt/spark/bin/spark-submit \
  --master spark://spark-master.bdsp.svc.cluster.local:7077 \
  /opt/bdsp/src/processing/batch_bronze_to_silver_daily.py \
  --start-date 2024-07-18 --end-date 2024-09-15 --batch-days 5

kubectl -n bdsp exec deploy/spark-batch-runner -- /opt/spark/bin/spark-submit \
  --master spark://spark-master.bdsp.svc.cluster.local:7077 \
  /opt/bdsp/src/processing/batch_silver_to_gold.py \
  --cutoff-ts "2024-09-07 00:00:00"
```

### Bước 5: Chạy 6 Thực nghiệm hệ thống & Đối soát 2 tầng
```bash
# Exp 1: Ma trận độ trễ cùng động cơ (Spark & ClickHouse, 7 ngày 01/09..07/09)
python3 experiments/run_exp1_same_engine_matrix.py

# Exp 2: So sánh 2 bố cục phân vùng Iceberg (14 ngày, 774,86 triệu dòng)
python3 experiments/run_exp2_layouts_14d.py

# Exp 3: Batch Strong Scaling (1 -> 2 -> 4 Spark Workers, 3 lần lặp)
bash experiments/run_exp3_scaleout_7d.sh

# Exp 4: Thông lượng Streaming Replay (54,2 triệu dòng bão Yagi 07/09)
bash experiments/run_exp4_replay_rate.sh

# Exp 5A/5B: Tiêm lỗi giết nóng Worker & Streaming Driver + Đối soát 2 tầng
bash experiments/run_exp5_fault_recovery.sh 5A
bash experiments/run_exp5_fault_recovery.sh 5B
python3 tests/integration/verify_two_level_reconciliation.py \
  --start "2024-09-06 00:00:00" --cutoff "2024-09-07 00:00:00" --end "2024-09-07 23:00:00"

# Exp 6 (Stretch): Kiểm chứng dữ liệu đến trễ & Event-Time Watermark 2 giờ
bash experiments/run_exp6_watermark.sh
```

---

## 4. Tóm tắt kết quả thực nghiệm chính

| Thực nghiệm | Quy mô đo kiểm | Kết quả nổi bật |
| :--- | :--- | :--- |
| **W1 (Bot Check)** | 20 trang mẫu `en`/`vi` (`07/09`) | `dump / api_user ≈ 1,000` (Wikimedia đã tiền lọc bot chuẩn) |
| **Exp 1 (Query Latency)** | 7 ngày (`438,35M` dòng), 5 truy vấn | ClickHouse Serving đạt **`18,3 – 37,1 ms`** (nhanh hơn **`174× – 2.213×`** so với S3 Parquet) |
| **Exp 2 (Iceberg Layout)** | 14 ngày (`774,86M` dòng) | Layout B (`days + lang + sort`) đọc nhanh hơn **`5,0× – 5,5×`**, TB `54,3 MiB`/tệp |
| **Exp 3 (Strong Scaling)** | `1 -> 2 -> 4` Workers (3 lần lặp) | Median `895s -> 630s -> 416s` ($S_4 = \mathbf{2,15\times}$, $E_4 = \mathbf{54\%}$) |
| **Exp 4 (Streaming Rate)** | `54,2M` bản ghi (`07/09`), 8 partitions | Bão hòa tại **`105.711 dòng/giây`** (~170× tốc độ thực trung bình) |
| **Exp 5A/5B (Fault Recovery)** | Giết nóng Worker & Streaming Driver | Phục hồi pod **`4s` / `8s`**; đối soát `vi` khớp **`4.257.029 / 4.257.029` (`diff = 0`)** |
| **Exp 6 (Watermark 2h)** | Tiêm sự kiện trễ `-1h` vs `-4h` | Chấp nhận `-1h` (`22:00`), loại bỏ `-4h` (`19:00`) bảo vệ State Store |
