#!/usr/bin/env bash
# Run on the Mac with the same staged binaries as the real unknown-tag proof.
set -euo pipefail
cd "$(dirname "$0")/../.."
source_file=probes/cc_step_replay/tests/async_bus.rs
git diff --quiet -- "$source_file"
git diff --cached --quiet -- "$source_file"
git add -- "$source_file"
git diff --stat -- "$source_file"
backup=$(mktemp)
output=$(mktemp)
cp "$source_file" "$backup"
# Install recovery before the first mutation; preserve the caller's source even
# if compilation, the scenario, or an assertion about its output fails.
trap 'cp "$backup" "$source_file"; touch "$source_file"; rm -f "$backup" "$output"; git diff --stat -- "$source_file"' EXIT
python3 - "$source_file" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
text = path.read_text()
start = text.index("async fn ctx_reduce(")
old = 'module_id: "magic-context".into(),'
at = text.index(old, start)
text = text[:at] + text[at:].replace(
    old, 'module_id: "missing-ctx-reduce-route".into(), // NON-VACUITY BREAK', 1
)
path.write_text(text)
PY
git diff --stat -- "$source_file"
cargo --version
set +e
cargo test --locked --manifest-path probes/cc_step_replay/Cargo.toml \
    --test async_bus private_magic_context_catches_up_drop_before_advance_notice \
    -- --ignored --exact --nocapture 2>&1 | tee "$output"
result=${PIPESTATUS[0]}
set -e
if [ "$result" -eq 0 ]; then
    echo "mutation did not redden private_magic_context_catches_up_drop_before_advance_notice" >&2
    exit 1
fi
python3 - "$output" <<'PY'
import pathlib
import sys

text = pathlib.Path(sys.argv[1]).read_text()
name = "private_magic_context_catches_up_drop_before_advance_notice"
assert f"test {name} ... FAILED" in text, text
assert "ctx_reduce tool call answered" in text, "mutation never reached ctx_reduce"
assert "0 passed; 1 failed" in text, "unexpected failure count"
print(f"Only {name} reddened, at the broken ctx_reduce route.")
PY
