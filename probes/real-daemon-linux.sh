#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# -lt 2 || $(uname -s) != Linux ]]; then
    echo "Usage (Linux only): $0 SUBCONSCIOUS_REPOSITORY CRATE [CRATE ...]" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/.." && pwd)"
repository="$(cd "$1" && pwd)"
shift
cd "$root"
packages=()
for crate in "$@"; do
    packages+=(-p "$crate")
done
pin="$(python3 - "$root/Cargo.toml" <<'PY'
import sys, tomllib
with open(sys.argv[1], 'rb') as f:
    print(tomllib.load(f)['workspace']['metadata']['subc-test-daemon']['rev'])
PY
)"
[[ $(git -C "$repository" rev-parse "$pin^{commit}") == "$pin" ]]
export RUSTC_WRAPPER='' CARGO_BUILD_RUSTC_WRAPPER=''
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target/real-daemon-linux}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR="$(cd "$CARGO_TARGET_DIR" && pwd)"
jobs=${LINUX_DAEMON_JOBS:-16}
evidence="${LINUX_DAEMON_EVIDENCE:-$root/.cortexkit/internal-docs/investigations/real-daemon-linux-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$evidence"
evidence="$(cd "$evidence" && pwd)"
export LINUX_DAEMON_EVIDENCE="$evidence"
if [[ ${KIT_RESOURCE_WATCHDOG_PID:-} != "$PPID" ]]; then
    exec python3 "$root/probes/linux_resource_watchdog.py" --log "$evidence/resource.log" \
        --case real-daemon -- bash "$root/probes/real-daemon-linux.sh" "$repository" "$@"
fi
work="$(mktemp -d "${TMPDIR:?}/real-daemon-linux.XXXXXX")"
trap 'rm -rf "$work"' EXIT
sub="$work/sub"
mkdir -p "$sub"
git -C "$repository" archive "$pin" | tar -x -C "$sub"
# Test fixtures validate Git HEAD; borrow objects without changing the attachment.
git -C "$sub" init --quiet
git -C "$repository" rev-parse --path-format=absolute --git-path objects > "$sub/.git/objects/info/alternates"
git -C "$sub" update-ref --no-deref HEAD "$pin"
export THALAMUS_SUBCONSCIOUS_ROOT="$sub"
{
    printf 'Runner revision: '; git rev-parse HEAD
    printf 'Daemon revision: '; git -C "$sub" rev-parse HEAD
    printf 'Packages: %s\n' "$*"
    rustc --version
    cargo --version
    cargo nextest --version
    python3 --version
    uname -sm
} | tee "$evidence/versions.txt"
echo "Evidence: $evidence"
cargo build --locked --manifest-path "$sub/Cargo.toml" --bin ck-subc \
    --target-dir "$CARGO_TARGET_DIR/daemon-$pin" -j "$jobs" \
    --message-format=json-render-diagnostics > "$evidence/daemon-build.jsonl" \
    2> >(tee "$evidence/daemon-build.log" >&2)
THALAMUS_SUBCONSCIOUS_BIN="$(python3 - "$evidence/daemon-build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    print(next(m['executable'] for m in map(json.loads, f)
               if m.get('reason') == 'compiler-artifact'
               and m.get('target', {}).get('name') == 'ck-subc' and m.get('executable')))
PY
)"
export THALAMUS_SUBCONSCIOUS_BIN
set +e
cargo nextest run --locked "${packages[@]}" -j "$jobs" -E 'kind(test)' \
    --run-ignored=all --no-fail-fast --no-capture 2>&1 | tee "$evidence/nextest.log"
status=${PIPESTATUS[0]}
set -e
printf 'nextest exit status: %s\n' "$status" | tee "$evidence/status.txt"
echo "Evidence retained under $evidence (copy it out before an ephemeral job is removed)."
exit "$status"
