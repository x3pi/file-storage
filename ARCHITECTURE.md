# TÀI LIỆU KIẾN TRÚC HỆ THỐNG & SỔ TAY VẬN HÀNH FILE STORAGE

Tài liệu này mô tả toàn bộ kiến trúc hệ thống lưu trữ phân tán Web3, cơ chế chuyển đổi dự phòng RPC thông minh (Smart RPC Failover), và hướng dẫn chi tiết: **"Khi nào cần thay đổi gì thì sửa ở file nào"** để bảo trì dễ dàng và lâu dài.

---

## 1. TỔNG QUAN KIẾN TRÚC HỆ THỐNG

Hệ thống gồm 3 thành phần chính:
1. **Frontend Web3 DApp** (`Upload-down-file/client`): Giao diện người dùng trên trình duyệt (React + TypeScript + Viem).
2. **Storage Nodes Backend** (`server-file`): Các server Rust xử lý lưu trữ tệp thưa (sparse files), truyền tải qua giao thức WebTransport/QUIC (HTTP/3 over UDP).
3. **Smart Contracts** (`file/`): Chạy trên EVM chain (Chain ID 991), quản lý đăng ký hợp đồng, thông tin tệp, phân quyền tải, và cấu hình cụm máy chủ lưu trữ.

```mermaid
graph TD
    Client["Client Web3 DApp (Viem / React)"]
    SC["Smart Contracts (File_new.sol / Registry)"]
    
    subgraph StorageCluster ["Cụm Storage Rust Server"]
        Server1["Storage Server 1 (:7083 QUIC / :8083 WT)"]
        Server2["Storage Server 2 (:7084 QUIC / :8084 WT)"]
    end

    subgraph BlockchainCluster ["Cụm 5 Node Blockchain EVM"]
        Node1["Node 1: 116.118.92.254:8750 (Ưu tiên 1)"]
        Node2["Node 2: 49.213.71.191:8750 (Ưu tiên 2)"]
        Node3["Node 3: 61.28.233.146:8750 (Ưu tiên 3)"]
        Node4["Node 4: 61.28.238.209:8750 (Dự phòng 4)"]
        Node5["Node 5: 61.28.238.209:8751 (Dự phòng 5)"]
    end

    Client -->|"WebTransport / QUIC (Upload/Download)"| Server1
    Client -->|"WebTransport / QUIC (Upload/Download)"| Server2
    Client -->|"RPC Calls (smartFallbackTransport)"| BlockchainCluster
    Client -->|"Đọc/Ghi dữ liệu file"| SC

    Server1 -->|"RpcManager (Auto Failover)"| BlockchainCluster
    Server2 -->|"RpcManager (Auto Failover)"| BlockchainCluster
    Server1 -->|"TxManager (confirmUpload / confirmDownload)"| SC
    Server2 -->|"Listener (Quét sự kiện / Delete file)"| SC
```

---

## 2. CƠ CHẾ SMART RPC FAILOVER & AUTO-RECOVERY

Hệ thống kết nối tới 5 node của chain theo thứ tự ưu tiên:
1. `http://116.118.92.254:8750` | `ws://116.118.92.254:8750/ws` (Chính - nhanh nhất)
2. `http://49.213.71.191:8750` | `ws://49.213.71.191:8750/ws`
3. `http://61.28.233.146:8750` | `ws://61.28.233.146:8750/ws`
4. `http://61.28.238.209:8750` | `ws://61.28.238.209:8750/ws` (Dự phòng)
5. `http://61.28.238.209:8751` | `ws://61.28.238.209:8751/ws` (Dự phòng)

### 2.1. Khi nào RPC mới bị đổi?
* **Đổi khi**: Gặp các lỗi về **hạ tầng mạng và kết nối RPC** (Connection refused, Request timeout, Connection reset, HTTP 502/503/504).
* **KHÔNG đổi khi**: Các lỗi nghiệp vụ hoặc logic hợp đồng (Transaction Revert, Sai chữ ký, File not found, User not in whitelist). Lỗi nghiệp vụ nghĩa là RPC vẫn đang hoạt động tốt.

### 2.2. Cơ chế hoạt động trong runtime (`rpc_manager.rs`)
* **Mặc định**: Luôn lấy Node 1. Hai node dự phòng (Node 4 & 5) hoàn toàn không nhận request, đảm bảo tốc độ tối đa.
* **Khi có lỗi**: Node bị lỗi nhận "hình phạt cách ly" 30 giây (`penalty_until`). Lượt gọi ngay tiếp theo của server sẽ tự động bốc Node kế tiếp (Node 2 $\to$ Node 3...).
* **Tự động phục hồi (Auto-Recovery)**: Có luồng chạy ngầm (`background_probe_loop`) cứ 10 giây ping nhẹ `eth_blockNumber` các node đang bị phạt. Khi Node 1 sống lại, nó lập tức gỡ phạt và kéo lưu lượng về lại Node 1, **không bao giờ bị kẹt ở node dự phòng chậm**.

---

## 3. SỔ TAY VẬN HÀNH: KHI NÀO THAY ĐỔI GÌ THÌ SỬA Ở FILE NÀO?

Bảng tra cứu nhanh khi bảo trì, vận hành và nâng cấp hệ thống:

| Tình huống cần thay đổi | File cần chỉnh sửa | Chi tiết thao tác |
| :--- | :--- | :--- |
| **1. Thêm / đổi / xóa node RPC hoặc WebSocket của Chain** | • `server-file/.env.server1`<br>• `server-file/.env.server2`<br>• `client/src/constants/customChain.ts` | • Cập nhật chuỗi URL cách nhau bởi dấu phẩy tại biến `RPC_URLS` và `WS_URLS`.<br>• Ở frontend client, cập nhật mảng `RPC_URL_LIST` và `WS_URL_LIST`. |
| **2. Thêm / sửa máy chủ lưu trữ (Storage Server Endpoint)** | • On-chain: `file/File_new.sol`<br>• Backend: `server-file/.env.serverX` | • Gọi hàm `addServer(id, name, httpUrl, httpsUrl)` hoặc `updateServer` trên contract.<br>• Client DApp tự động đọc danh sách qua hàm `getAllServers()` on-chain, không cần sửa cứng URL.<br>• Tạo file `.env` mới cho server nếu chạy thêm process. |
| **3. Di chuyển dữ liệu sang máy chủ mới (Data Migration)** | • `server-file/migrate_storage.sh` | • Sử dụng script có sẵn: `./migrate_storage.sh <user@ip> <remote_dir>`.<br>• Script tự động giữ tệp thưa (`-S`), nén đường truyền (`-z`), kiểm tra toàn vẹn (`-c`) và tự động retry. |
| **4. Thay đổi địa chỉ hợp đồng Smart Contract** | • `server-file/.env.server1`<br>• `server-file/.env.server2`<br>• `client/src/constants/contracts.ts` | • Cập nhật biến `CONTRACT_ADDRESS` trong 2 file `.env`.<br>• Cập nhật địa chỉ tại file `contracts.ts` phía client. |
| **5. Cập nhật mã nguồn Smart Contract (ABI thay đổi)** | • `file/File_new.sol`<br>• `client/src/abi/File.json` | • Compile contract trên Remix hoặc tool deploy.<br>• Copy toàn bộ file ABI mới vào `client/src/abi/File.json`. |
| **6. Đổi cổng mạng WebTransport / QUIC của server** | • `server-file/.env.server1`<br>• `server-file/.env.server2` | • Chỉnh sửa `QUIC_ADDR` (mặc định `:7083`, `:7084`) và `HTTP_ADDR` (mặc định `:8083`, `:8084`).<br>• Mở port firewall (UFW) và port forward trên router mạng. |
| **7. Khởi động lại hoặc dừng cụm server Rust** | • `server-file/run.sh`<br>• `server-file/kill.sh` | • `./run.sh`: Biên dịch bản release và khởi chạy trong tmux session `rust_servers`.<br>• `./kill.sh`: Dừng toàn bộ các server đang chạy.<br>• `tmux attach -t rust_servers`: Vào xem log trực tiếp của server 1 và server 2. |

---

## 4. CẤU TRÚC THƯ MỤC DỰ ÁN

```
file-storage/
├── file/                       # Hợp đồng thông minh Solidity
│   ├── File_new.sol            # Hợp đồng chính: quản lý file, vote, ServerConfig
│   └── FileContractRegistry.sol# Hợp đồng danh bạ quản lý các phiên bản File contract
│
├── server-file/                # Máy chủ lưu trữ Rust (Backend)
│   ├── .env.server1            # Biến môi trường Server 1 (:7083 / :8083)
│   ├── .env.server2            # Biến môi trường Server 2 (:7084 / :8084)
│   ├── migrate_storage.sh      # Tool di chuyển dữ liệu giữa các server Ubuntu
│   ├── run.sh / kill.sh        # Script khởi chạy và dừng cụm server bằng tmux
│   └── src/
│       ├── rpc_manager.rs      # Quản lý 5 RPC/WS: Strict Priority Failover & Recovery
│       ├── config.rs           # Nạp cấu hình từ .env (RPC_URLS, WS_URLS)
│       ├── app.rs              # App state, tạo Provider động theo get_rpc_url()
│       ├── listener.rs         # Quét sự kiện on-chain thời gian thực & quét bù
│       ├── ethereum.rs         # Gửi TX xác nhận on-chain (confirm upload/download)
│       ├── wt_server.rs        # WebTransport HTTP/3 over QUIC server
│       ├── download_manager.rs # Xử lý session tải file
│       └── tests.rs            # Toàn bộ 29 unit tests bảo đảm độ tin cậy
│
└── client/ (Upload-down-file)  # Giao diện Web3 DApp
    └── src/
        ├── constants/
        │   ├── customChain.ts  # Cấu hình 5 RPC/WS với viem fallback(rank: false)
        │   └── contracts.ts    # Địa chỉ các contract
        ├── utils/
        │   ├── fileUpload.ts   # Tải file lên server qua WebTransport
        │   └── fileDownload.ts # Tải file về qua WebTransport
        └── components/         # Giao diện UI người dùng
```

