#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]] || ! command -v cygpath >/dev/null; then
    echo "Usage (native Windows Git Bash): $0 scratch-directory [offline-input-directory]" >&2
    exit 2
fi
mkdir -p "$1"
scratch=$(cd "$1" && pwd)
offline=${2:-}
for version in 2.6.7 2.7.0; do
    archive=()
    if [[ -n "$offline" ]]; then archive=("$offline/$version/cli-windows-x64-$version.tgz"); fi
    bash probes/opencode-windows/fetch.sh "$scratch/$version" "$version" "${archive[@]}"
done

mkdir -p "$scratch/pi" "$scratch/npm-cache"
cp pi-extension/thalamus/package{,-lock}.json "$scratch/pi/"
npm_options=()
if [[ -n "$offline" ]]; then
    tar -xzf "$offline/pi-npm-cache.tar.gz" -C "$scratch/npm-cache"
    npm_options=(--offline)
fi
npm ci --ignore-scripts --no-audit --no-fund --cache "$scratch/npm-cache" --prefix "$scratch/pi" "${npm_options[@]}"

cat >"$scratch/nextest.toml" <<'EOF'
[profile.personal-windows]
slow-timeout = { period = "60s", terminate-after = 3 }
EOF
THALAMUS_OPENCODE2_BIN=$(cygpath -aw "$scratch/2.6.7/opencode.exe")
THALAMUS_OPENCODE2_COMPARE_BIN=$(cygpath -aw "$scratch/2.7.0/opencode.exe")
PI_BIN=$(cygpath -aw "$scratch/pi/node_modules/.bin/pi.cmd")
export THALAMUS_OPENCODE2_BIN THALAMUS_OPENCODE2_COMPARE_BIN PI_BIN
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --config-file "$scratch/nextest.toml" --profile personal-windows --run-ignored only \
    --test-threads 1 --no-fail-fast \
    -E 'test(/personal::(installed::check::tests::real_|apps::tests::windows_real::real_personal_windows_)/)'
