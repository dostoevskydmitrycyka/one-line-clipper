#!/bin/bash
# Opens the Fan / Sigma Clipper UI inside AutoHub (starts AutoHub server if not running)
BOT_DIR="/Users/hariomsingh/Desktop/onelineclips/costome thumbnial/yt-studio-bot"
cd "$BOT_DIR"
mkdir -p logs

if lsof -i :8765 -sTCP:LISTEN >/dev/null 2>&1; then
  open "http://127.0.0.1:8765/fan"
  echo "Fan / Sigma Clipper is already running at http://127.0.0.1:8765/fan"
  exit 0
fi

PY="$BOT_DIR/.venv/bin/python3"
nohup "$PY" "$BOT_DIR/ui_server.py" --no-browser > "$BOT_DIR/logs/ui_server.log" 2>&1 < /dev/null &

for i in $(seq 1 25); do
  if lsof -i :8765 -sTCP:LISTEN >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

open "http://127.0.0.1:8765/fan"
echo "Fan / Sigma Clipper opened at http://127.0.0.1:8765/fan"
