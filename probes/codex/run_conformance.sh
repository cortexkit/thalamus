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
driver_test='gateway::conformance::real_codex_gateway_conformance_driver'
driver_listing="$("$THALAMUS_CODEX_DRIVER_BIN" "$driver_test" --list --ignored --exact)"
printf '%s\n' "$driver_listing" | tee "$out/driver-tests.txt"
[[ "$driver_listing" == "$driver_test: test"* ]] || { echo 'Codex driver test not found' >&2; exit 2; }
test_name='real_daemon_tests::codex_conformance::real_codex_gateway_conformance'
run_test() {
  cargo test --locked -p thalamus-module --features codex-conformance --test credential_wire_vectors "$test_name" -- --ignored --exact --nocapture
}
run_test 2>&1 | tee "$out/baseline.log"
printf 'Evidence: %s\n' "$out"
