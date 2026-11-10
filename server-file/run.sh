#!/bin/bash

SESSION="rust_servers"

# Xử lý cờ dòng lệnh: Mặc định tự động xóa thư mục storage, dùng --keep (-k) để giữ lại
KEEP_STORAGE=false
for arg in "$@"; do
  case $arg in
    --keep|-k)
      KEEP_STORAGE=true
      shift
      ;;
    --clean|-c)
      KEEP_STORAGE=false
      shift
      ;;
    --help|-h)
      echo "Sử dụng: ./run.sh [TÙY CHỌN]"
      echo "Tùy chọn:"
      echo "  --keep, -k    Giữ lại thư mục storage hiện tại (mặc định sẽ tự động xóa)"
      echo "  --clean, -c   Xóa thư mục storage trước khi chạy (mặc định)"
      echo "  --help, -h    Hiển thị trợ giúp"
      exit 0
      ;;
  esac
done

# Nếu session đã tồn tại, thì attach lại luôn
tmux has-session -t $SESSION 2>/dev/null
if [ $? == 0 ]; then
  echo "Session '$SESSION' already running. Attaching..."
  tmux attach -t $SESSION
  exit 0
fi

get_env_val() {
  local env_file="$1"
  local key="$2"
  if [ -f "$env_file" ]; then
    grep -E "^[[:space:]]*${key}=" "$env_file" | head -n 1 | cut -d'=' -f2 | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//"
  fi
}

# Tự động dọn dẹp thư mục storage nếu không có cờ --keep
if [ "$KEEP_STORAGE" = false ]; then
  STORAGE1=$(get_env_val .env.server1 STORAGE_ROOT)
  STORAGE2=$(get_env_val .env.server2 STORAGE_ROOT)

  STORAGE1=${STORAGE1:-./storage_7083}
  STORAGE2=${STORAGE2:-./storage_7084}

  echo "🧹 [Clean] Đang tự động dọn dẹp thư mục storage ($STORAGE1, $STORAGE2)..."
  echo "   (Mẹo: Dùng './run.sh --keep' nếu muốn giữ lại dữ liệu)"
  rm -rf "$STORAGE1" "$STORAGE2"
else
  echo "💾 [Keep] Giữ lại dữ liệu các thư mục storage hiện tại."
fi

# Build release trước ở ngoài terminal để phát hiện ngay nếu có lỗi biên dịch
echo "🔨 Đang kiểm tra & build Rust (release)..."
if ! cargo build --release; then
  echo "❌ Build thất bại! Vui lòng kiểm tra lỗi biên dịch ở trên trước khi khởi động server."
  exit 1
fi
echo "✅ Build hoàn tất!"

# Lấy địa chỉ QUIC từ file .env để hiển thị
QUIC1=$(get_env_val .env.server1 QUIC_ADDR)
QUIC1=${QUIC1:-0.0.0.0:7081}

QUIC2=$(get_env_val .env.server2 QUIC_ADDR)
QUIC2=${QUIC2:-0.0.0.0:7082}

# Tạo session mới, pane 1 chạy server 1 với .env.server1
tmux new-session -d -s $SESSION -n server1 "echo 'Starting server 1 ($QUIC1) with .env.server1 (RELEASE)...'; ENV_FILE=.env.server1 ./target/release/storage-rust; echo ''; echo '⚠️ Server 1 đã dừng.'; exec bash"

# Tạo thêm pane bên phải cho server 2 với .env.server2
tmux split-window -h -t $SESSION "echo 'Starting server 2 ($QUIC2) with .env.server2 (RELEASE)...'; ENV_FILE=.env.server2 ./target/release/storage-rust; echo ''; echo '⚠️ Server 2 đã dừng.'; exec bash"

# Điều chỉnh layout cho dễ nhìn
tmux select-layout -t $SESSION tiled

# Hiện GUI
tmux attach -t $SESSION
