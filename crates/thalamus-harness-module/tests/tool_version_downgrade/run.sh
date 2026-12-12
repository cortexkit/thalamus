#!/usr/bin/env bash
# Run from the repository root on Linux. The current runner writes a private store;
# a test executable built from the pinned older runner opens and reads that store.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
cd "$root"

# Pin the parent of the first tool-version contract update on the cleanup-oc1
# integration branch so this always tests the same older reader.
base=ffd202716430356eb544b034fcf6ef9c52b06cb3
mkdir -p "$root/target/scratch"
scratch=$(mktemp -d "$root/target/scratch/tool-version-downgrade.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
old="$scratch/old"
export THALAMUS_TOOL_VERSION_DOWNGRADE_DIR="$scratch/store"
mkdir "$THALAMUS_TOOL_VERSION_DOWNGRADE_DIR"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR=$(cd "$CARGO_TARGET_DIR" && pwd -P)

git archive "$base" | gzip > "$scratch/source.tar.gz"
git cat-file commit "$base" > "$scratch/commit"
bash scripts/extract-pinned-tree.sh "$scratch/source.tar.gz" "$scratch/commit" "$old" "$base"

module=crates/thalamus-harness-module
reader="$module/src/runner/tool_version_downgrade_reader.rs"
runner="$module/src/runner.rs"
cp "$module/tests/tool_version_downgrade/read_old.rs" "$old/$reader"
printf '\n#[cfg(test)]\nmod tool_version_downgrade_reader;\n' >> "$old/$runner"
git -C "$old" add -N -- "$reader"
test "$(git -C "$old" diff --name-only HEAD)" = "$(printf '%s\n' "$runner" "$reader")"
git -C "$old" diff --check HEAD
git -C "$old" diff --stat HEAD

cargo test --locked -p thalamus-harness-module --features test-support --lib -- \
    --ignored --exact runner_tests::head_tools_tests::tool_version_tests::write_store_for_tool_version_downgrade
# An exact libtest filter succeeds even if it matches nothing. Require the fixture
# before the old executable runs so a renamed or missing writer cannot pass.
test -s "$THALAMUS_TOOL_VERSION_DOWNGRADE_DIR/store.db"
test -s "$THALAMUS_TOOL_VERSION_DOWNGRADE_DIR/expected.json"
(
    cd "$old"
    cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
        --no-tests fail -E 'test(=runner::tool_version_downgrade_reader::pre_tool_versions_runner_lists_the_new_stores_records)'
)
