#!/bin/bash
set -euo pipefail

# ==============================================================================
# Cài đặt & khởi chạy 2 server (server1, server2) dưới dạng systemd service
# - Tự động khởi động lại khi reboot máy chủ (systemctl enable)
# - Tự động restart sau 5 giây nếu tiến trình gặp sự cố/crash
# - QUY TẮC AN TOÀN DỮ LIỆU: Tuyệt đối KHÔNG xóa ./storage_7083, ./storage_7084
# ==============================================================================

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

SERVICE_TEMPLATE="storage-rust@.service"
SYSTEMD_DEST="/etc/systemd/system/${SERVICE_TEMPLATE}"
INSTANCES=("server1" "server2")
TMUX_SESSION="rust_servers"

# Xác định user thực (tránh chạy service hoặc build cargo bằng root)
if [ -n "${SUDO_USER:-}" ] && [ "$SUDO_USER" != "root" ]; then
  TARGET_USER="$SUDO_USER"
else
  TARGET_USER="$(whoami)"
fi

if [ "$TARGET_USER" = "root" ]; then
  echo "❌ Vui lòng chạy script bằng user thường (vd: ./setup_systemd.sh), không đăng nhập trực tiếp bằng root."
  exit 1
fi

TARGET_GROUP="$(id -gn "$TARGET_USER")"
TARGET_HOME="$(eval echo "~$TARGET_USER")"

# 1. Kiểm tra file cấu hình .env và service template
for inst in "${INSTANCES[@]}"; do
  if [ ! -f "$DIR/.env.$inst" ]; then
    echo "❌ Không tìm thấy file cấu hình: $DIR/.env.$inst"
    exit 1
  fi
done

if [ ! -f "$DIR/$SERVICE_TEMPLATE" ]; then
  echo "❌ Không tìm thấy file template: $DIR/$SERVICE_TEMPLATE"
  exit 1
fi

# 2. Build bản release trước khi dừng server cũ (nếu lỗi build thì server cũ vẫn chạy)
echo "🔨 Đang build Rust (release) với user '$TARGET_USER'..."
BUILD_CMD="export PATH=\"$TARGET_HOME/.cargo/bin:\$PATH\"; cd \"$DIR\" && cargo build --release"
if [ "$(whoami)" = "$TARGET_USER" ]; then
  bash -c "$BUILD_CMD"
else
  su - "$TARGET_USER" -c "$BUILD_CMD"
fi
echo "✅ Build hoàn tất!"

# 3. Dừng các tiến trình cũ (systemd cũ, tmux session cũ, hoặc tiến trình chạy tay)
echo "🛑 Đang dừng các phiên bản chạy cũ (nếu có)..."
for inst in "${INSTANCES[@]}"; do
  sudo systemctl stop "storage-rust@${inst}.service" 2>/dev/null || true
done

if tmux has-session -t "$TMUX_SESSION" 2>/dev/null; then
  tmux kill-session -t "$TMUX_SESSION" 2>/dev/null || true
  echo " - Đã dừng tmux session '$TMUX_SESSION'."
fi

pkill -u "$TARGET_USER" -f "target/release/storage-rust" 2>/dev/null || true
sleep 1

# 4. Cài đặt file unit vào /etc/systemd/system/ (tự động điền đúng user & đường dẫn hiện tại)
echo "📝 Đang cài đặt $SYSTEMD_DEST (User=$TARGET_USER, Dir=$DIR)..."
TMP_UNIT="$(mktemp)"
sed \
  -e "s|^User=.*|User=${TARGET_USER}|" \
  -e "s|^Group=.*|Group=${TARGET_GROUP}|" \
  -e "s|^WorkingDirectory=.*|WorkingDirectory=${DIR}|" \
  -e "s|^ExecStart=.*|ExecStart=${DIR}/target/release/storage-rust|" \
  "$DIR/$SERVICE_TEMPLATE" > "$TMP_UNIT"

sudo install -m 644 "$TMP_UNIT" "$SYSTEMD_DEST"
rm -f "$TMP_UNIT"

# 5. Reload systemd, bật tự khởi động cùng hệ thống và khởi chạy 2 service
echo "⚙️  Đang reload systemd và kích hoạt auto-start..."
sudo systemctl daemon-reload

for inst in "${INSTANCES[@]}"; do
  sudo systemctl enable "storage-rust@${inst}.service"
  sudo systemctl restart "storage-rust@${inst}.service"
done

sleep 2

echo ""
echo "=================================================================="
echo "✅ CÀI ĐẶT HOÀN TẤT! Trạng thái các service:"
echo "=================================================================="
for inst in "${INSTANCES[@]}"; do
  STATUS="$(systemctl is-active "storage-rust@${inst}.service" || true)"
  ENABLED="$(systemctl is-enabled "storage-rust@${inst}.service" || true)"
  echo " - storage-rust@${inst}.service : active=${STATUS}, boot=${ENABLED}"
done

echo ""
echo "📌 Các lệnh quản lý thường dùng:"
echo "  • Xem trạng thái : sudo systemctl status storage-rust@server1 storage-rust@server2"
echo "  • Xem log live   : journalctl -u storage-rust@server1 -f"
echo "                     journalctl -u storage-rust@server2 -f"
echo "  • Restart lại    : sudo systemctl restart storage-rust@server1 storage-rust@server2"
echo "  • Dừng service   : sudo systemctl stop storage-rust@server1 storage-rust@server2"
echo "  • Tắt auto-start : sudo systemctl disable storage-rust@server1 storage-rust@server2"
echo "  • Build & deploy lại sau khi sửa code: ./setup_systemd.sh"

