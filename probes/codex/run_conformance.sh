#!/bin/bash
# Run on macOS, not on the remote Linux builder: Codex uses the Mac sandbox.
set -euo pipefail
export RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER=
cd "$(dirname "$0")/../.."
export THALAMUS_CODEX_BIN="$(command -v codex)"
version="$("$THALAMUS_CODEX_BIN" --version)"
printf '%s\n' "$version"
[[ "$version" == 'codex-cli 0.144.0' ]] || { echo 'Refusing a different Codex version' >&2; exit 2; }
: "${THALAMUS_SUBCONSCIOUS_ROOT:?Set this to a clean checkout at workspace.metadata.subc-test-daemon.rev}"
out=".cortexkit/internal-docs/investigations/codex-gateway-conformance/$(date +%Y%m%d-%H%M%S)-$$"
mkdir -p "$out"
cargo --version | tee "$out/toolchain.txt"
python3 --version | tee -a "$out/toolchain.txt"
cargo test --locked -p thalamus-harness-codex --lib --no-run --message-format=json > "$out/driver-build.jsonl"
export THALAMUS_CODEX_DRIVER_BIN
THALAMUS_CODEX_DRIVER_BIN="$(python3 - "$out/driver-build.jsonl" <<'PY'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1])]
paths = [row['executable'] for row in rows if row.get('reason') == 'compiler-artifact'
         and row.get('target', {}).get('name') == 'thalamus_harness_codex'
         and row.get('profile', {}).get('test') and row.get('executable')]
assert len(paths) == 1, paths
print(paths[0])
PY
)"
test_name='real_daemon_tests::codex_conformance::real_codex_gateway_conformance'
run_test() {
  cargo test --locked -p thalamus-module --features codex-conformance --test credential_wire_vectors "$test_name" -- --ignored --exact --nocapture
}
run_test 2>&1 | tee "$out/baseline.log"
if [[ "${1:-}" == 'mutate' ]]; then
  # Python 3.11+ supplies tomllib; no package download or TOML compatibility shim.
  python3 -c 'import tomllib'
  [[ -z "$(git status --porcelain --untracked-files=normal)" ]] || { echo 'Mutation replays require a clean worktree' >&2; exit 2; }
  for id in codex-conformance-dummy-stripping codex-conformance-account-header codex-conformance-lane-isolation; do
    file="$(python3 - "$id" <<'PY'
import sys, tomllib
row = next(r for r in tomllib.load(open('mutations.d/core.toml', 'rb'))['control'] if r['id'] == sys.argv[1])
print(row['file'])
PY
)"
    git add -- "$file"
    [[ -z "$(git diff --stat)" ]] || exit 2
    restore() { git checkout -- "$file"; touch "$file"; }
    trap restore EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    python3 - "$id" <<'PY'
from pathlib import Path
import sys, tomllib
row = next(r for r in tomllib.load(open('mutations.d/core.toml', 'rb'))['control'] if r['id'] == sys.argv[1])
path = Path(row['file'])
source = path.read_text()
assert source.count(row['old']) == 1, 'mutation anchor must match once'
path.write_text(source.replace(row['old'], row['new']))
PY
    git diff --stat | tee "$out/$id.applied.stat"
    [[ -s "$out/$id.applied.stat" ]] || exit 2
    set +e
    run_test > "$out/$id.log" 2>&1
    code=$?
    set -e
    restore
    git diff --stat | tee "$out/$id.restored.stat"
    [[ ! -s "$out/$id.restored.stat" ]] || exit 2
    trap - EXIT INT TERM
    # A compiler failure or an unrelated failing test is not a mutation proof.
    python3 - "$out/$id.log" "$test_name" "$code" <<'PY'
from pathlib import Path
import re, sys
text = Path(sys.argv[1]).read_text()
sections = re.findall(r'^failures:\n((?:[ \t]+\S+[ \t]*\n)+)\ntest result:', text, re.M)
failed = sections[-1].split() if sections else []
assert int(sys.argv[3]) != 0 and failed == [sys.argv[2]], (failed, text[-2000:])
assert re.search(r'test result: FAILED\. 0 passed; 1 failed;', text), text[-2000:]
print('reddened:', sys.argv[2])
PY
  done
  run_test 2>&1 | tee "$out/restored-green.log"
fi
printf 'Evidence: %s\n' "$out"
