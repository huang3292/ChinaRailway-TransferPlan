#!/usr/bin/env bash
set -eu

export PYTHONUTF8=1
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
cd "$SCRIPT_DIR"

PYTHON_BIN=""
if command -v python >/dev/null 2>&1; then
    PYTHON_BIN="python"
elif command -v python3 >/dev/null 2>&1; then
    PYTHON_BIN="python3"
fi

if [ -z "$PYTHON_BIN" ] || ! "$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' >/dev/null 2>&1; then
    echo "未检测到 Python 3.10+，正在通过 Termux pkg 安装..."
    pkg update -y
    pkg install -y python
    PYTHON_BIN="python"
fi

if ! "$PYTHON_BIN" -c 'import sys; raise SystemExit(sys.version_info < (3, 10))' >/dev/null 2>&1; then
    echo "错误：需要 Python 3.10 或更高版本。" >&2
    exit 1
fi

mkdir -p data

if [ -z "${PORT:-}" ]; then
    PORT="$("$PYTHON_BIN" -S - <<'PY'
import socket
for port in range(3000, 3020):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            continue
        print(port)
        break
else:
    raise SystemExit("3000–3019 端口均不可用")
PY
)"
fi

URL="http://127.0.0.1:${PORT}/"
echo "12306 智能中转服务已启动: ${URL}"
echo "数据目录: ${SCRIPT_DIR}/data"
echo "按 Ctrl+C 停止服务。"

if command -v termux-open-url >/dev/null 2>&1; then
    (sleep 1; termux-open-url "${URL}" >/dev/null 2>&1 || true) &
fi

exec "$PYTHON_BIN" -S -m app.server --host 127.0.0.1 --port "${PORT}"
