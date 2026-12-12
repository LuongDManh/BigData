# Phân hệ 1: Hạ tầng Tự động hóa trên Google Cloud (Ansible + GCP Multi-AZ VPC + K3s)

## 1. Khởi tạo 6 VM `e2-highmem-4` (`380 GB SSD/node`) trên GCP (`us-central1-a/b/c`)
Sau khi bấm *"Upgrade to full account"* trên GCP Console để mở trần `24 vCPU` (vẫn dùng \$300 Free Trial credit), chạy lệnh `gcloud` tạo nhanh 6 VM trên 3 Availability Zones trong cùng `default` VPC:

```bash
# Zone A: vm-1 (Control) & vm-3 (Worker 1)
gcloud compute instances create vm-1 vm-3 \
  --zone=us-central1-a --machine-type=e2-highmem-4 \
  --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=380GB --boot-disk-type=pd-balanced --tags=bdsp-node

# Zone B: vm-2 (Serving) & vm-4 (Worker 2)
gcloud compute instances create vm-2 vm-4 \
  --zone=us-central1-b --machine-type=e2-highmem-4 \
  --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=380GB --boot-disk-type=pd-balanced --tags=bdsp-node

# Zone C: vm-5 (Worker 3 + Seaweed Master-2) & vm-6 (Worker 4)
gcloud compute instances create vm-5 vm-6 \
  --zone=us-central1-c --machine-type=e2-highmem-4 \
  --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=380GB --boot-disk-type=pd-balanced --tags=bdsp-node

# Mở cổng truy cập Web UI (Grafana :30300, K3s API :6443) từ IP máy cá nhân của bạn:
MY_IP="$(curl -fsSL https://ifconfig.me)/32"
gcloud compute firewall-rules create allow-bdsp-admin \
  --allow=tcp:22,tcp:6443,tcp:30300,tcp:8088 --source-ranges="${MY_IP}" --target-tags=bdsp-node
```
*(Mạng nội bộ `default` của GCP đã có sẵn rule `default-allow-internal` cho phép toàn bộ giao thức giữa 6 VM trong `10.128.0.0/20` với `RTT < 0.5 ms`, không cần cài Tailscale).*

## 2. Cấu hình Inventory & Secrets (Không commit lên Git)
```bash
cp infra/ansible/inventory/hosts.example.ini infra/ansible/inventory/hosts.ini
cp infra/ansible/group_vars/vault.example.yml infra/ansible/group_vars/vault.yml
# Điền External IP & Private VPC IP (10.128.0.x) của 6 VM vào hosts.ini, điền SSH backup key vào vault.yml
ansible-vault encrypt infra/ansible/group_vars/vault.yml
```

## 3. Chạy Playbook 01 — OS Tuning, Đồng bộ `/opt/bdsp`, Cài Docker & Đo Kiểm Mạng VPC
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/01_os_tailscale_and_w1_bench.yml
```
Playbook tự động:
- Đặt hostname chuẩn `vm-1..vm-6`, tinh chỉnh kernel `sysctl`/`nofile`, tạo các thư mục dữ liệu SSD và đồng bộ mã nguồn vào `/opt/bdsp` trên cả 6 máy.
- Kiểm tra `RTT < 5 ms` và xuất bảng thông lượng **`iperf3`** (4 luồng song song qua VPC Multi-AZ) vào `/tmp/gcp_vpc_iperf3_matrix.csv` trên `vm-1`.
- Cài Docker Engine trên `vm-1` để build & push 2 custom images lên Docker Hub cá nhân.

## 4. Chạy Playbook 02 — Dựng Cụm K3s 6-Node Multi-AZ & Backup 6 Giờ Chéo Zone
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/02_k3s_cluster_and_backups.yml --ask-vault-pass
export KUBECONFIG=$(pwd)/kubeconfig.yaml
kubectl get nodes -L node-role,rack,gcp-zone,seaweed-master
```

## 5. Kiểm định Sức khỏe Cụm
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/verify_cluster_health.yml
```
