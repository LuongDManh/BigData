# Phân hệ 1: Hạ tầng Tự động hóa (Ansible + Tailscale + K3s ARM64)

## 1. Chuẩn bị trên Oracle Cloud (Trước khi chạy Ansible)
1. Mỗi thành viên (3 tài khoản OCI Always Free trong cùng 1 Home Region Châu Á) tạo **2 VM `VM.Standard.A1.Flex`** (`2 OCPU`, `12 GB RAM`, `100 GB Boot Volume`, Ubuntu 24.04 ARM64). Không tạo máy AMD Micro để giữ trọn `200 GB` Block Volume/tài khoản.
2. Đặt 3 dải VCN CIDR không trùng lặp:
   - Account 1 (`vm-1`, `vm-3`): `10.1.0.0/16`
   - Account 2 (`vm-2`, `vm-4`): `10.2.0.0/16`
   - Account 3 (`vm-5`, `vm-6`): `10.3.0.0/16`
3. Trong **OCI Security List** của cả 3 VCN, thêm Ingress Rule mở **UDP port `41641`** (`0.0.0.0/0`) để Tailscale thiết lập kết nối Direct WireGuard P2P, và TCP port `22` (SSH từ IP nhóm).
4. Trong **Tailscale Admin Console**:
   - Thêm tag `tag:bdsp-node` trong ACLs (`tagOwners`).
   - Tạo 1 **Reusable Auth Key** gắn sẵn `tag:bdsp-node`.

## 2. Cấu hình Inventory & Secrets (Không commit lên Git)
```bash
cp infra/ansible/inventory/hosts.example.ini infra/ansible/inventory/hosts.ini
cp infra/ansible/group_vars/vault.example.yml infra/ansible/group_vars/vault.yml
# Điền IP công khai 6 VM vào hosts.ini, điền Tailscale Auth Key & SSH backup key vào vault.yml
ansible-vault encrypt infra/ansible/group_vars/vault.yml
```

## 3. Chạy Tuần 1 — OS Tuning, Tailscale Direct P2P & Cổng Đo Kiểm W1
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/01_os_tailscale_and_w1_bench.yml --ask-vault-pass
```
Playbook tự động kiểm tra:
- Cả 6 VM là `aarch64`, mở `UDP 41641` trong `iptables` của OCI Ubuntu.
- **Cổng W1 Gate 1:** `tailscale ping` từ `vm-1` tới 5 node còn lại phải là **Direct P2P (không qua DERP)** và **`RTT < 10 ms`**.
- Xuất bảng thông lượng **`iperf3`** (4 luồng song song) vào `/tmp/w1_iperf3_matrix.csv` trên `vm-1`.
- Cài sẵn Docker trên `vm-1` để chạy thử script ETL 24 file bằng Spark `local[2]` ngay trong Tuần 1.

*(Sau khi Tailscale hoạt động, đổi `ansible_host` trong `hosts.ini` sang IP Tailscale `100.x.y.z` để quản trị toàn bộ cụm qua mạng riêng mã hóa).*

## 4. Chạy Nửa Cuối Tuần 2 — Dựng Cụm K3s 6-Node & Backup 6 Giờ
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/02_k3s_cluster_and_backups.yml --ask-vault-pass
export KUBECONFIG=$(pwd)/kubeconfig.yaml
kubectl get nodes -L node-role,rack,seaweed-master
```

## 5. Kiểm định Sức khỏe Cụm
```bash
cd infra/ansible
ansible-playbook -i inventory/hosts.ini playbooks/verify_cluster_health.yml
```
