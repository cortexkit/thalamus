#!/usr/bin/env bash
# Download on a networked machine; stage on an offline macOS arm64 build runner.
# Download mode never executes a downloaded host or Node binary, or package scripts.
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
MODE=${1:?usage: fetch.sh download <bundle> | stage <bundle> <destination>}
BUNDLE=${2:?bundle folder}
mkdir -p "$BUNDLE"
BUNDLE=$(cd "$BUNDLE" && pwd)
NODE_VERSION=24.11.1
OC_INTEGRITY='sha512-cYrIzW8CvYc52INFA/cXmw7U2mk+JNWaV+olH7AflYqa/5srSrA/hbLwF7G1N4QTRMtOFrmeTM0LVN81q396sg=='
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
    npm pack --ignore-scripts --pack-destination "$BUNDLE" '@opencode/cli-darwin-arm64@2.3.2'
    npm pack --ignore-scripts --pack-destination "$BUNDLE" '@anthropic-ai/claude-code-darwin-arm64@2.1.331'
    integrity "$BUNDLE/opencode-cli-darwin-arm64-2.3.2.tgz" "$OC_INTEGRITY"
    integrity "$BUNDLE/anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz" "$CC_INTEGRITY"
    cp "$ROOT/pi-extension/thalamus/package.json" "$ROOT/pi-extension/thalamus/package-lock.json" "$WORK/"
    npm ci --ignore-scripts --no-audit --no-fund --prefix "$WORK"
    tar -czf "$BUNDLE/pi-1.6.0-dependencies.tar.gz" -C "$WORK" node_modules package.json package-lock.json
    curl -fsSL "https://nodejs.org/dist/v$NODE_VERSION/node-v$NODE_VERSION-darwin-arm64.tar.gz" -o "$BUNDLE/node-v$NODE_VERSION-darwin-arm64.tar.gz"
    curl -fsSL "https://nodejs.org/dist/v$NODE_VERSION/SHASUMS256.txt" -o "$WORK/NODE-SHASUMS256.txt"
    python3 - "$WORK/NODE-SHASUMS256.txt" "$BUNDLE/node-v$NODE_VERSION-darwin-arm64.tar.gz" <<'PY'
import hashlib, pathlib, sys
manifest, artifact = map(pathlib.Path, sys.argv[1:])
expected = next(line.split()[0] for line in manifest.read_text().splitlines() if line.split()[-1] == artifact.name)
if hashlib.sha256(artifact.read_bytes()).hexdigest() != expected:
    raise SystemExit("refusing: Node SHASUMS256 mismatch")
PY
    (cd "$BUNDLE" && shasum -a 256 opencode-cli-darwin-arm64-2.3.2.tgz anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz pi-1.6.0-dependencies.tar.gz "node-v$NODE_VERSION-darwin-arm64.tar.gz" > SHA256SUMS)
    ;;
  stage)
    [ "$(uname -s)" = Darwin ] && [ "$(uname -m)" = arm64 ] || { echo 'needs macOS arm64' >&2; exit 2; }
    DEST=${3:?destination}
    (cd "$BUNDLE" && shasum -a 256 -c SHA256SUMS)
    integrity "$BUNDLE/opencode-cli-darwin-arm64-2.3.2.tgz" "$OC_INTEGRITY"
    integrity "$BUNDLE/anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz" "$CC_INTEGRITY"
    mkdir -p "$DEST/opencode2" "$DEST/claude-code" "$DEST/pi" "$DEST/node"
    tar -xzf "$BUNDLE/opencode-cli-darwin-arm64-2.3.2.tgz" -C "$DEST/opencode2"
    tar -xzf "$BUNDLE/anthropic-ai-claude-code-darwin-arm64-2.1.331.tgz" -C "$DEST/claude-code"
    tar -xzf "$BUNDLE/pi-1.6.0-dependencies.tar.gz" -C "$DEST/pi"
    tar -xzf "$BUNDLE/node-v$NODE_VERSION-darwin-arm64.tar.gz" -C "$DEST/node" --strip-components=1
    (cd "$DEST" && printf '%s\n' \
      '635c523002b6eaf897597facba703729794cb07bdb59044d5e173b07b77ff934  opencode2/package/bin/opencode' \
      '4874591dc39bff1188921b82cbeb8a44e3a33b0f92c888b3d43639b9344101f7  claude-code/package/claude' | shasum -a 256 -c)
    source "$ROOT/probes/macos-hosts/node-link.sh"
    stage_node_modules "$DEST/pi/node_modules" "$ROOT/pi-extension/thalamus/node_modules"
    export PATH="$DEST/node/bin:$PATH"
    mkdir -p "$DEST/home"
    export HOME="$DEST/home" XDG_CONFIG_HOME="$DEST/home/config" XDG_DATA_HOME="$DEST/home/data" XDG_CACHE_HOME="$DEST/home/cache" XDG_STATE_HOME="$DEST/home/state"
    [ "$("$DEST/opencode2/package/bin/opencode" --version)" = 'opencode v2.3.2' ]
    [ "$("$DEST/claude-code/package/claude" --version)" = '2.1.331 (Claude Code)' ]
    [ "$("$DEST/pi/node_modules/.bin/pi" --version)" = '1.6.0' ]
    [ "$(node --version)" = "v$NODE_VERSION" ]
    printf 'staged: OpenCode 2.3.2, Pi 1.6.0, Claude Code 2.1.331, Node %s\n' "$NODE_VERSION"
    ;;
  *) echo "unknown mode: $MODE" >&2; exit 2 ;;
esac
