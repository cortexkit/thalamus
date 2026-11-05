#!/bin/bash
# Offline test of real-haiku.sh's plumbing (proxy, driver, checker), for a
# Linux build machine: installs Claude Code 2.1.318 into a temporary folder
# and runs real-haiku.sh with the stand-in server as the "upstream", a dummy
# API key and fresh config folders. It proves the script runs end to end; it
# measures nothing about the real model.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=$(mktemp -d /tmp/ccspike-plumbing.XXXXXX)
mkdir -p "$WORK/install" "$WORK/home/cfg" "$WORK/home/tmp" "$WORK/standin"
(cd "$WORK/install" && npm init -y >/dev/null && npm install --no-audit --no-fund @anthropic-ai/claude-code@2.1.318 >/dev/null 2>&1)
CLAUDE=$(ls "$WORK"/install/node_modules/@anthropic-ai/claude-code-linux-*/claude | head -1)
python3 "$HERE/standin.py" --out "$WORK/standin" --config-dir "$WORK/home/cfg" --port-file "$WORK/standin/port" &
SP=$!
trap 'kill $SP 2>/dev/null || true' EXIT
for _ in $(seq 1 50); do [ -s "$WORK/standin/port" ] && break; sleep 0.1; done
env -i PATH=/usr/local/bin:/usr/bin:/bin HOME="$WORK/home" TMPDIR="$WORK/home/tmp" \
  CLAUDE_CONFIG_DIR="$WORK/home/cfg" CLAUDE_BIN="$CLAUDE" \
  ANTHROPIC_BASE_URL="http://127.0.0.1:$(cat "$WORK/standin/port")" ANTHROPIC_API_KEY=sk-ant-standin-dummy \
  CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1 DISABLE_TELEMETRY=1 DISABLE_AUTOUPDATER=1 \
  bash "$HERE/real-haiku.sh"
echo "stand-in saw $(wc -l < "$WORK/standin/requests.jsonl") requests"
