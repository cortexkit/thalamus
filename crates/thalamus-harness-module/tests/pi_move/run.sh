#!/usr/bin/env bash
# The real Pi 1.5.0 move proof, on Linux: a head runs on the module as the base build ran
# it (Pi heads as their own module, `thalamus-pi`), then `move-sessions` copies it into a
# `thalamus-harness` store and the merged build's module serves it.
#
# 1. The base build (f4b1bf49e) is unpacked from git into target/scratch/pi-move/old,
#    with this folder's moved_old.rs added to its Pi head tests, and built there with its
#    own CARGO_TARGET_DIR. Its test runs a head and saves the store, the Pi session file
#    and the reads to target/scratch/pi-move/out.
# 2. This checkout's test pi_head::open::tests::moved moves the session and compares.
#
# Run from the repository root: bash crates/thalamus-harness-module/tests/pi_move/run.sh
set -euo pipefail
root="$(pwd)"
base=f4b1bf49e
scratch="$root/target/scratch/pi-move"
old="$scratch/old"
out="$scratch/out"
mkdir -p "$scratch"
if [[ ! -f "$old/Cargo.toml" ]]; then
    mkdir -p "$old"
    git archive "$base" | tar -x -C "$old"
fi
tests="$old/crates/thalamus-harness-module/src/pi_head/open/tests.rs"
cp "$root/crates/thalamus-harness-module/tests/pi_move/moved_old.rs" \
    "$old/crates/thalamus-harness-module/src/pi_head/open/tests/moved_old.rs"
grep -q '^mod moved_old;' "$tests" || sed -i 's/^mod export;$/mod export;\nmod moved_old;/' "$tests"
grep -q '^mod moved_old;' "$tests"

(cd "$root/pi-extension/thalamus" && npm ci --no-audit --no-fund >/dev/null)
(cd "$old/pi-extension/thalamus" && npm ci --no-audit --no-fund >/dev/null)
export PI_BIN="$root/pi-extension/thalamus/node_modules/.bin/pi"
"$PI_BIN" --version

rm -rf "$out"
mkdir -p "$out"
echo "=== before the move: base $base as thalamus-pi"
(cd "$old" && CARGO_TARGET_DIR="$old/target" PI_MOVE_OUT="$out" \
    cargo test --locked -p thalamus-harness-module --features test-support --lib -- \
    --ignored --exact pi_head::open::tests::moved_old::real_pi_head_before_the_move --nocapture)
echo "=== after the move: this checkout as thalamus-harness"
PI_MOVE_IN="$out" cargo test --locked -p thalamus-harness-module --features test-support --lib -- \
    --ignored --exact \
    pi_head::open::tests::moved::real_pi_head_moved_from_thalamus_pi_keeps_its_history_view_and_calls \
    --nocapture
