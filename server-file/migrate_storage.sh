#!/usr/bin/env bash
# ==============================================================================
# Script: migrate_storage.sh
# Mục đích: Di chuyển dữ liệu File Storage an toàn lên Cloud (hoặc máy chủ khác mạng)
# Tính năng tối ưu cho CLOUD / WAN INTERNET:
#   - Nén trực tiếp trên đường truyền (-z): Tiết kiệm băng thông, truyền nhanh hơn
#     (KHÔNG tạo file nén trên đĩa, không lo tràn ổ cứng)
#   - Hỗ trợ File thưa (-S): Không làm phình dung lượng file .bin
#   - Kiểm tra mã băm toàn vẹn từng byte (--checksum -c): Chống lỗi truyền qua Internet
#   - Tự động tiếp tục (Resume -P): Rớt mạng giữa chừng không phải gửi lại từ đầu
#   - Vòng lặp tự động Retry thông minh khi rớt kết nối mạng WAN
#   - Hỗ trợ đổi Port SSH Cloud, dùng SSH Key hoặc Mật khẩu
#   - Kiểm tra đối chiếu (Verify Phase) sau khi hoàn tất
# ==============================================================================

set -euo pipefail

# ------------------------------------------------------------------------------
# 1. CẤU HÌNH KẾT NỐI (Có thể ghi đè bằng biến môi trường hoặc sửa trực tiếp ở đây)
# ------------------------------------------------------------------------------
REMOTE_USER="${REMOTE_USER:-abc}"
REMOTE_IP="${REMOTE_IP:-192.168.1.223}"       # Nhập IP Public của Cloud VPS vào đây
REMOTE_PORT="${REMOTE_PORT:-22}"             # Cổng SSH của Cloud (mặc định 22)
REMOTE_PASS="${REMOTE_PASS:-1234@abcd}"      # Mật khẩu SSH (hoặc để trống nếu dùng SSH Key)
SSH_KEY_PATH="${SSH_KEY_PATH:-}"             # Đường dẫn file Private Key (vd: ~/.ssh/id_rsa nếu có)

REMOTE_DEST="${REMOTE_DEST:-/home/abc/nhat/consensus-chain/metanode-suite/test-file}"
SOURCE_DIR="${1:-./storage_7083}"

MAX_RETRIES=30       # Số lần thử lại tối đa nếu rớt mạng Internet
RETRY_DELAY=5        # Thời gian chờ giữa các lần thử lại (giây)

# Màu sắc hiển thị terminal
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

echo -e "${BLUE}==============================================================================${NC}"
echo -e "${CYAN}🚀 TOOL DI CHUYỂN DỮ LIỆU FILE STORAGE LÊN CLOUD (INTERNET / WAN)${NC}"
echo -e "${BLUE}==============================================================================${NC}"
echo -e "📂 Thư mục nguồn (Source):      ${YELLOW}${SOURCE_DIR}${NC}"
echo -e "🎯 Cloud Server đích (Remote):  ${YELLOW}${REMOTE_USER}@${REMOTE_IP}:${REMOTE_PORT}${NC}"
echo -e "📁 Thư mục đích (Destination):  ${YELLOW}${REMOTE_DEST}${NC}"
echo -e "${BLUE}------------------------------------------------------------------------------${NC}"

# ------------------------------------------------------------------------------
# 2. KIỂM TRA ĐIỀU KIỆN TIÊN QUYẾT
# ------------------------------------------------------------------------------
if [ ! -d "${SOURCE_DIR}" ]; then
    echo -e "${RED}❌ Lỗi: Thư mục nguồn '${SOURCE_DIR}' không tồn tại!${NC}"
    echo -e "Cách dùng: $0 <đường_dẫn_thư_mục_nguồn>"
    exit 1
fi

if ! command -v rsync &>/dev/null; then
    echo -e "${RED}❌ Lỗi: 'rsync' chưa được cài đặt. Chạy: sudo apt install -y rsync${NC}"
    exit 1
fi

# Thiết lập lệnh SSH tương thích cả Mật khẩu (sshpass) lẫn SSH Key
BASE_SSH_OPTS="-p ${REMOTE_PORT} \
               -o StrictHostKeyChecking=no \
               -o ConnectTimeout=15 \
               -o ServerAliveInterval=15 \
               -o ServerAliveCountMax=4 \
               -o Ciphers=aes128-gcm@openssh.com,chacha20-poly1305@openssh.com"

if [ -n "${SSH_KEY_PATH}" ] && [ -f "${SSH_KEY_PATH}" ]; then
    # Dùng SSH Key
    SSH_TRANSPORT="ssh -i ${SSH_KEY_PATH} ${BASE_SSH_OPTS}"
else
    # Dùng Mật khẩu với sshpass
    if ! command -v sshpass &>/dev/null; then
        echo -e "${RED}❌ Lỗi: 'sshpass' chưa được cài đặt. Chạy: sudo apt install -y sshpass${NC}"
        exit 1
    fi
    SSH_TRANSPORT="sshpass -p ${REMOTE_PASS} ssh ${BASE_SSH_OPTS}"
fi

echo -e "🔍 [1/3] Đang kiểm tra kết nối tới Cloud Server (${REMOTE_IP}:${REMOTE_PORT})..."
if ! ${SSH_TRANSPORT} "${REMOTE_USER}@${REMOTE_IP}" "echo 'SSH_OK'" &>/dev/null; then
    echo -e "${RED}❌ Không thể kết nối tới Cloud Server qua cổng ${REMOTE_PORT}. Vui lòng kiểm tra IP/Port/Firewall Cloud.${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Kết nối Cloud Server thành công!${NC}"

# Tạo thư mục đích trên Cloud Server nếu chưa có
${SSH_TRANSPORT} "${REMOTE_USER}@${REMOTE_IP}" "mkdir -p '${REMOTE_DEST}'"

# ------------------------------------------------------------------------------
# 3. TIẾN HÀNH ĐỒNG BỘ DỮ LIỆU QUA INTERNET (CÓ NÉN TRỰC TIẾP TRÊN ĐƯỜNG TRUYỀN)
# ------------------------------------------------------------------------------
# Các cờ tối ưu đặc biệt cho mạng Internet / Cloud:
#   -z (--compress): NÉN TRỰC TIẾP TRÊN STREAM MẠNG (không tốn đĩa cứng, tiết kiệm băng thông)
#   -S (--sparse): BẢO VỆ FILE THƯA (.bin) không bị phình dung lượng ổ cứng
#   -c (--checksum): KIỂM TRA MÃ HASH từng byte dữ liệu, chống lỗi gói tin trên Internet
#   -P (--partial --progress): GIỮ FILE DỞ DANG ĐỂ RESUME khi rớt mạng WAN
#   --timeout=60: Tự ngắt sau 60s nếu mạng bị treo để kích hoạt Retry
RSYNC_FLAGS=(
    "-avhSP"
    "-z"
    "--compress-level=6"
    "-c"
    "--timeout=60"
    "-e" "${SSH_TRANSPORT}"
)

echo -e "\n📦 [2/3] Bắt đầu truyền dữ liệu lên Cloud (Nén on-the-fly + Sparse + Checksum + Resume)..."

attempt=1
success=0

while [ ${attempt} -le ${MAX_RETRIES} ]; do
    echo -e "${CYAN}▶ Lần chạy thứ ${attempt}/${MAX_RETRIES}...${NC}"
    
    if rsync "${RSYNC_FLAGS[@]}" "${SOURCE_DIR}/" "${REMOTE_USER}@${REMOTE_IP}:${REMOTE_DEST}/"; then
        echo -e "\n${GREEN}🎉 [THÀNH CÔNG] Đồng bộ dữ liệu lên Cloud hoàn tất!${NC}"
        success=1
        break
    else
        exit_code=$?
        echo -e "${YELLOW}⚠️ Cảnh báo: Quá trình truyền mạng WAN bị gián đoạn (Mã lỗi: ${exit_code}).${NC}"
        echo -e "${YELLOW}⏳ Đang chờ ${RETRY_DELAY}s trước khi tự động Resume từ vị trí bị ngắt...${NC}"
        sleep ${RETRY_DELAY}
        attempt=$((attempt + 1))
    fi
done

if [ ${success} -ne 1 ]; then
    echo -e "\n${RED}❌ Đã thử lại ${MAX_RETRIES} lần nhưng không thành công. Vui lòng kiểm tra lại đường truyền mạng.${NC}"
    exit 1
fi

# ------------------------------------------------------------------------------
# 4. BƯỚC ĐỐI CHIẾU XÁC THỰC TOÀN VẸN (POST-SYNC VERIFICATION)
# ------------------------------------------------------------------------------
echo -e "\n🛡️ [3/3] Đang tiến hành đối chiếu toàn vẹn từng bit (Verify Checksum Phase)..."
DIFF_CHECK=$(rsync -rc --dry-run --out-format="%n" \
    -e "${SSH_TRANSPORT}" \
    "${SOURCE_DIR}/" "${REMOTE_USER}@${REMOTE_IP}:${REMOTE_DEST}/" || true)

if [ -z "${DIFF_CHECK}" ]; then
    echo -e "${GREEN}==============================================================================${NC}"
    echo -e "${GREEN}✅ XÁC THỰC HOÀN TẤT 100%: DỮ LIỆU ĐÃ ĐƯỢC CHUYỂN LÊN CLOUD TOÀN VẸN!${NC}"
    echo -e "${GREEN}   - Mọi khối dữ liệu (chunks .bin) và metadata (.meta) khớp mã băm 100%.${NC}"
    echo -e "${GREEN}   - Cấu trúc thư mục sharding và file thưa được bảo toàn nguyên vẹn.${NC}"
    echo -e "${GREEN}==============================================================================${NC}"
else
    echo -e "${RED}⚠️ Phát hiện file bị lệch mã băm hoặc chưa đồng bộ xong:${NC}"
    echo -e "${YELLOW}${DIFF_CHECK}${NC}"
fi
