#!/usr/bin/env bash
# Download on a networked machine; stage on an offline macOS arm64 build runner.
# Download mode never executes a downloaded host or Node binary, or package scripts.
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
MODE=${1:?usage: fetch.sh download <bundle> [version] | stage <bundle> <destination> [version]}
BUNDLE=${2:?bundle folder}
case "$MODE" in
  download) OC_VERSION=${3:-${MACOS_OPENCODE_VERSION:-2.5.1}} ;;
  # The restart-survival runner can select a non-default bundle through its environment.
  stage) OC_VERSION=${4:-${MACOS_OPENCODE_VERSION:-2.5.1}} ;;
  *) echo "unknown mode: $MODE" >&2; exit 2 ;;
esac
case "$OC_VERSION" in
  2.3.2)
    OC_INTEGRITY='sha512-cYrIzW8CvYc52INFA/cXmw7U2mk+JNWaV+olH7AflYqa/5srSrA/hbLwF7G1N4QTRMtOFrmeTM0LVN81q396sg=='
    OC_SHA256=635c523002b6eaf897597facba703729794cb07bdb59044d5e173b07b77ff934
    ;;
  2.4.1)
    OC_INTEGRITY='sha512-r6PIZl5wqFxVYfVFjm2JK4uf1a3YT7FMEVTODJF/1hKe6wBdK7THzbAM1SSyuRuMnSkDb9+dd8xNOk9zQK6trg=='
    OC_SHA256=e465e8ad79c632149699878465225aecec183b8a1fb23727f60731f5c11c9cc9
    ;;
  2.4.2)
    OC_INTEGRITY='sha512-vQr0GEmoWTqtd1u0JTmakB9Gy4E1gXGssEPTNc4rJAcXpWhcjnXaDqJ8VgD8cuC/qLz9BTC8aiGhEALMJ32GcA=='
    OC_SHA256=9b6f58a81c3f151496f7001fd355020e9e92e9b89681fade4c6f100e09bc8e2e
    ;;
  2.4.3)
    OC_INTEGRITY='sha512-KFNPhfu4arZQU2wbR0pSfXzzuMuwXHp0WyVnsxAk/RPiVtkDxFbtJFGmBa7+TREyvpCER3on0W/US7eqo4HZEw=='
    OC_SHA256=2e6df47d81d3e5783a4d559ae9d502efe6f62c0a29a9497daa931106366c10f8
    ;;
  2.4.5)
    OC_INTEGRITY='sha512-cmA4auFTAzS6XkN5An08OChETyUbUN9GJsPoEbWczwvMWCyykkJkWyZMxH0OAlWdMie8Ct51ZDn6Z5sn0xSNIA=='
    OC_SHA256=946d56e33f6887931a8b4a77169084ac9efe8da5865d3f4f5b71cfb9f38d726d
    ;;
  2.4.6)
    OC_INTEGRITY='sha512-ofQ6QaPmN1JvCQqM/n+VWDKM6dibb5TH6TH+97bXXY77hJBIfNCIpv2kU3RNWpLzherLGQDUKriPh7/mdOGGsA=='
    OC_SHA256=d70e06a81dd8649f8b7fec89a3064d1f4690b05f356b10df7f0beec3ce6a250f
    ;;
  2.5.0)
    OC_INTEGRITY='sha512-+/D3cveWid1s0QH26OXiUZjswtNt4PO2qV10ddHhQckV+mfvfXFdDssIULNirLuW24tGKhufuY/bW3WDwuxwUQ=='
    OC_SHA256=52dc2da18359f8f0b39d7fafed41a530bdb6dbcf2a8a7715bbc19b69d9b2b815
    ;;
  2.5.1)
    OC_INTEGRITY='sha512-MrYv7MmRl4WB5o2Vo/B4JrfRMR1pvb7ModuSb0uWBngZ8nS0ZxNKMsrTgKv/mcZEtIwAOXzNq6amQILneAsxVQ=='
    OC_SHA256=4f257ba99f62159f66a449b3142b094789a65b24cdfc6954aecb4d707dd3bd05
    ;;
  *) echo "Unsupported OpenCode version: $OC_VERSION" >&2; exit 2 ;;
esac
OC_ARCHIVE="opencode-cli-darwin-arm64-$OC_VERSION.tgz"
mkdir -p "$BUNDLE"
BUNDLE=$(cd "$BUNDLE" && pwd)
NODE_VERSION=24.11.1
PI_VERSION=1.10.0
PI_ARCHIVE="pi-$PI_VERSION-dependencies.tar.gz"
CC_INTEGRITY='sha512-SVQmG05M7G/Lrbr3qUXDQXaV6+jEHudR9rSdsGjM0/zBjbZJh/mC812DwT3rHCA8rGlPC+HLfTwbvqmNQWNJZw=='

integrity() {
  python3 - "$1" "$2" <<'PY'
import base64, hashlib, pathlib, sys
path, expected = sys.argv[1:]
actual = "sha512-" + base64.b64encode(hashlib.sha512(pathlib.Path(path).read_bytes()).digest()).decode()
if actual != expected:
    raise SystemExit("refusing: registry integrity mismatch: " + path)
PY
}

case "$MODE" in
  download)
    WORK="$ROOT/target/scratch/macos-host-download-$$"
    mkdir -p "$WORK"
    trap 'rm -rf "$WORK"' EXIT
    npm pack --ignore-scripts --pack-destination "$BUNDLE" "@opencode/cli-darwin-arm64@$OC_VERSION"
    npm pack --ignore-scripts --pack-destination "$BUNDLE" '@anthropic-ai/claude-code-darwin-arm64@2.1.331'
    integrity "$BUNDLE/$OC_ARCHIVE" "$OC_INTEGRITY"
    integrity "$BUNDLE/anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz" "$CC_INTEGRITY"
    cp "$ROOT/pi-extension/thalamus/package.json" "$ROOT/pi-extension/thalamus/package-lock.json" "$WORK/"
    npm ci --ignore-scripts --no-audit --no-fund --prefix "$WORK"
    tar -czf "$BUNDLE/$PI_ARCHIVE" -C "$WORK" node_modules package.json package-lock.json
    curl -fsSL "https://nodejs.org/dist/v$NODE_VERSION/node-v$NODE_VERSION-darwin-arm64.tar.gz" -o "$BUNDLE/node-v$NODE_VERSION-darwin-arm64.tar.gz"
    curl -fsSL "https://nodejs.org/dist/v$NODE_VERSION/SHASUMS256.txt" -o "$WORK/NODE-SHASUMS256.txt"
    python3 - "$WORK/NODE-SHASUMS256.txt" "$BUNDLE/node-v$NODE_VERSION-darwin-arm64.tar.gz" <<'PY'
import hashlib, pathlib, sys
manifest, artifact = map(pathlib.Path, sys.argv[1:])
expected = next(line.split()[0] for line in manifest.read_text().splitlines() if line.split()[-1] == artifact.name)
if hashlib.sha256(artifact.read_bytes()).hexdigest() != expected:
    raise SystemExit("refusing: Node SHASUMS256 mismatch")
PY
    (cd "$BUNDLE" && shasum -a 256 "$OC_ARCHIVE" anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz "$PI_ARCHIVE" "node-v$NODE_VERSION-darwin-arm64.tar.gz" > SHA256SUMS)
    ;;
  stage)
    [ "$(uname -s)" = Darwin ] && [ "$(uname -m)" = arm64 ] || { echo 'needs macOS arm64' >&2; exit 2; }
    DEST=${3:?destination}
    (cd "$BUNDLE" && shasum -a 256 -c SHA256SUMS)
    integrity "$BUNDLE/$OC_ARCHIVE" "$OC_INTEGRITY"
    integrity "$BUNDLE/anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz" "$CC_INTEGRITY"
    mkdir -p "$DEST/opencode2" "$DEST/claude-code" "$DEST/pi" "$DEST/node"
    tar -xzf "$BUNDLE/$OC_ARCHIVE" -C "$DEST/opencode2"
    tar -xzf "$BUNDLE/anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz" -C "$DEST/claude-code"
    tar -xzf "$BUNDLE/$PI_ARCHIVE" -C "$DEST/pi"
    tar -xzf "$BUNDLE/node-v$NODE_VERSION-darwin-arm64.tar.gz" -C "$DEST/node" --strip-components=1
    (cd "$DEST" && printf '%s\n' \
      "$OC_SHA256  opencode2/package/bin/opencode" \
      '4874591dc39bff1188921b82cbeb8a44e3a33b0f92c888b3d43639b9344101f7  claude-code/package/claude' | shasum -a 256 -c)
    source "$ROOT/probes/macos-hosts/node-link.sh"
    stage_node_modules "$DEST/pi/node_modules" "$ROOT/pi-extension/thalamus/node_modules"
    export PATH="$DEST/node/bin:$PATH"
    mkdir -p "$DEST/home"
    export HOME="$DEST/home" XDG_CONFIG_HOME="$DEST/home/config" XDG_DATA_HOME="$DEST/home/data" XDG_CACHE_HOME="$DEST/home/cache" XDG_STATE_HOME="$DEST/home/state"
    [ "$("$DEST/opencode2/package/bin/opencode" --version)" = "opencode v$OC_VERSION" ]
    [ "$("$DEST/claude-code/package/claude" --version)" = '2.1.331 (Claude Code)' ]
    [ "$("$DEST/pi/node_modules/.bin/pi" --version)" = "$PI_VERSION" ]
    [ "$(node --version)" = "v$NODE_VERSION" ]
    printf 'staged: OpenCode %s, Pi %s, Claude Code 2.1.331, Node %s\n' "$OC_VERSION" "$PI_VERSION" "$NODE_VERSION"
    ;;
esac
