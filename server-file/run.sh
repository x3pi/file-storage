#!/bin/bash

# Đảm bảo đứng đúng thư mục script
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

SESSION="rust_servers"

# ==============================================================================
# QUY TẮC AN TOÀN DỮ LIỆU:
# Tuyệt đối KHÔNG tự động xóa dữ liệu storage (./storage_7083, ./storage_7084).
# Nếu muốn xóa dữ liệu, người dùng phải tự xóa thủ công bằng tay.
# ==============================================================================

# 1. Tự động dừng cụm server cũ nếu đang chạy
echo "🛑 Đang kiểm tra và dừng cụm server cũ..."
if tmux has-session -t $SESSION 2>/dev/null; then
  tmux kill-session -t $SESSION 2>/dev/null
  echo " - Đã dừng tmux session '$SESSION'."
fi

# Dọn các tiến trình storage-rust cũ còn sót lại (nếu có)
pkill -u "$USER" -f "target/release/storage-rust" 2>/dev/null
sleep 1
echo "✅ Cụm server cũ đã dừng hoàn toàn."

# 2. Tự động build lại phiên bản release mới nhất
echo "🔨 Đang kiểm tra & build Rust (release)..."
if ! cargo build --release; then
  echo "❌ Build thất bại! Vui lòng kiểm tra lỗi biên dịch ở trên trước khi khởi động server."
  exit 1
fi
echo "✅ Build hoàn tất!"

# 3. Lấy thông tin cấu hình từ file .env
get_env_val() {
  local env_file="$1"
  local key="$2"
  if [ -f "$env_file" ]; then
    grep -E "^[[:space:]]*${key}=" "$env_file" | head -n 1 | cut -d'=' -f2 | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//"
  fi
}

QUIC1=$(get_env_val .env.server1 QUIC_ADDR)
QUIC1=${QUIC1:-0.0.0.0:7083}

QUIC2=$(get_env_val .env.server2 QUIC_ADDR)
QUIC2=${QUIC2:-0.0.0.0:7084}

# 4. Khởi động 2 server trong tmux session mới (Dữ liệu storage giữ nguyên 100%)
echo "🚀 Đang khởi động Server 1 ($QUIC1) và Server 2 ($QUIC2)..."
tmux new-session -d -s $SESSION -n server1 "echo 'Starting server 1 ($QUIC1) with .env.server1 (RELEASE)...'; ENV_FILE=.env.server1 ./target/release/storage-rust; echo ''; echo '⚠️ Server 1 đã dừng.'; exec bash"

tmux split-window -h -t $SESSION "echo 'Starting server 2 ($QUIC2) with .env.server2 (RELEASE)...'; ENV_FILE=.env.server2 ./target/release/storage-rust; echo ''; echo '⚠️ Server 2 đã dừng.'; exec bash"

tmux select-layout -t $SESSION tiled

echo "✅ Khởi động thành công! Đang mở giao diện giám sát tmux..."
echo "ℹ️  Mẹo: Bấm 'Ctrl + B' rồi bấm 'D' để thoát khỏi tmux mà server vẫn chạy ngầm."
tmux attach -t $SESSION
