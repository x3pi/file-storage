#!/bin/bash

SESSION="rust_servers"

get_port() {
  local val="$1"
  echo "$val" | awk -F: '{print $NF}' | tr -d ' "'
}

get_env_val() {
  local env_file="$1"
  local key="$2"
  if [ -f "$env_file" ]; then
    grep -E "^[[:space:]]*${key}=" "$env_file" | head -n 1 | cut -d'=' -f2
  fi
}

# Thu thập tất cả các port cấu hình từ file .env
PORTS=()
for env_file in .env.server1 .env.server2; do
  for key in QUIC_ADDR HTTP_ADDR PORT; do
    raw=$(get_env_val "$env_file" "$key")
    if [ -n "$raw" ]; then
      port=$(get_port "$raw")
      if [[ "$port" =~ ^[0-9]+$ ]]; then
        PORTS+=("$port")
      fi
    fi
  done
done

# Fallback thêm các port mặc định
PORTS+=(7081 7082 8083 8084)
# Lọc trùng lặp port
UNIQUE_PORTS=($(echo "${PORTS[@]}" | tr ' ' '\n' | sort -u | tr '\n' ' '))

echo "🛑 Dừng tất cả tiến trình Rust đang chạy trên các cổng (${UNIQUE_PORTS[*]})..."
for PORT in "${UNIQUE_PORTS[@]}"; do
  PID=$(lsof -t -i:$PORT 2>/dev/null)
  if [ -n "$PID" ]; then
    echo " - Kill port $PORT (PID: $PID)"
    kill -9 $PID 2>/dev/null || sudo kill -9 $PID 2>/dev/null
  else
    echo " - Port $PORT trống."
  fi
done

echo "🧹 Dừng tmux session nếu đang chạy..."
tmux has-session -t $SESSION 2>/dev/null
if [ $? == 0 ]; then
  tmux kill-session -t $SESSION
  echo " - Đã kill session '$SESSION'."
else
  echo " - Không có session '$SESSION' nào đang chạy."
fi

echo "✅ Dọn dẹp hoàn tất!"
