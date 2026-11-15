#!/usr/bin/env bash
# Run on the offline macOS arm64 builder. The networked download and integrity
# verification are fetch.sh's download mode; no installed account or store is used.
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$ROOT"
MODE=${1:-macos}
BUNDLE=${MACOS_HOST_BUNDLE:-$ROOT/probes/macos-hosts/staging-inputs}
WORK=$ROOT/target/scratch/macos-restart-survival
mkdir -p "$WORK"
HOSTS=${MACOS_HOST_STAGE:-${TMPDIR%/}/thalamus-macos-hosts}
bash "$ROOT/probes/macos-hosts/fetch.sh" stage "$BUNDLE" "$HOSTS"
export PATH="$HOSTS/node/bin:$PATH"
export THALAMUS_OPENCODE2_BIN="$HOSTS/opencode2/package/bin/opencode"
export THALAMUS_CLAUDE_CODE_BIN="$HOSTS/claude-code/package/claude"
export PI_BIN="$HOSTS/pi/node_modules/.bin/pi"
SUBC_REPOSITORY=${THALAMUS_SUBCONSCIOUS_REPOSITORY:?absolute path to the read-only subconscious checkout}
PIN=$(cargo metadata --locked --offline --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["subc-test-daemon"]["rev"])')

archive_tree() {
  local repository=$1 revision=$2 destination=$3
  if [ -d "$destination/.git" ]; then
    git -C "$repository" rev-parse --path-format=absolute --git-path objects > "$destination/.git/objects/info/alternates"
    if [ "$(git -C "$destination" rev-parse HEAD)" = "$revision" ] && [ -z "$(git -C "$destination" status --porcelain)" ]; then
      return
    fi
    # Keep the workspace's target/ cache. A previous fixture commit may have been
    # amended out of the runner's object snapshot, so remove from the index rather
    # than asking reset to read that old commit's tree.
    git -C "$destination" ls-files -z | python3 -c '
import pathlib,sys
root=pathlib.Path(sys.argv[1])
for name in sys.stdin.buffer.read().split(b"\0"):
    if name:
        (root / name.decode()).unlink(missing_ok=True)
' "$destination"
  fi
  mkdir -p "$destination"
  git -C "$repository" archive "$revision" | tar -x -C "$destination"
  # tar gives every file the commit's time, and cargo decides what to rebuild by file
  # time. A commit made before the last build here finished would then look already
  # built, and the rig would test the previous commit's code. Stamp the sources now.
  find "$destination" -path "$destination/target" -prune -o -type f -exec touch {} +
  git -C "$destination" init -q
  git -C "$repository" rev-parse --path-format=absolute --git-path objects > "$destination/.git/objects/info/alternates"
  git -C "$destination" update-ref --no-deref HEAD "$revision"
  git -C "$destination" read-tree HEAD
  test -z "$(git -C "$destination" status --porcelain)"
}

# Each archived tree builds into its own target/ folder, whatever CARGO_TARGET_DIR the
# job was started with. A build runner may set one target folder for a whole job. This
# script builds the module twice, from two trees of this workspace at different commits
# (the current build and the next one the swap case places over it). Sharing one target
# folder lets cargo reuse the first tree's build-script output for the second, so both
# binaries report the same commit and the swap case finds no second build.
target_directory() {
  printf '%s/target\n' "$1"
}

build_in_own_target() {
  local source=$1
  shift
  CARGO_TARGET_DIR="$(target_directory "$source")" nice -n 10 cargo build --locked --offline --release --manifest-path "$source/Cargo.toml" "$@"
}

archive_tree "$SUBC_REPOSITORY" "$PIN" "$WORK/subconscious"
export THALAMUS_SUBCONSCIOUS_ROOT="$WORK/subconscious"
build_in_own_target "$THALAMUS_SUBCONSCIOUS_ROOT" -p subc-core --bin ck-subc --bin ck
mkdir -p "$WORK/bin"
cp "$(target_directory "$THALAMUS_SUBCONSCIOUS_ROOT")/release/ck-subc" "$WORK/bin/ck-subc"
cp "$(target_directory "$THALAMUS_SUBCONSCIOUS_ROOT")/release/ck" "$WORK/bin/ck"
export THALAMUS_SUBCONSCIOUS_BIN="$WORK/bin/ck-subc" THALAMUS_STAGING_CK_BIN="$WORK/bin/ck"
printf 'pinned daemon source: %s (%s)\n' "$PIN" "$(git -C "$THALAMUS_SUBCONSCIOUS_ROOT" status --porcelain)"

build_card() {
  local source=$1 label=$2 output=$WORK/bin/$2/ck-thalamus-harness
  build_in_own_target "$source" -p thalamus-harness-module --bin ck-thalamus-harness
  mkdir -p "$(dirname "$output")"
  cp "$(target_directory "$source")/release/ck-thalamus-harness" "$output"
  source "$ROOT/scripts/stage-compatibility.sh"
  stage_refuse_test_hooks "$output"
  strip -S -x "$output"
  codesign --force --sign - --identifier ck-thalamus-harness "$output"
  codesign --verify --strict "$output"
  "$output" --version
}

case "$MODE" in
  fleet)
    OLD_PIN=$(cargo metadata --locked --offline --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["restart-survival"]["pre-slice-2-rev"])')
    if [ ! -d "$WORK/production/.git" ]; then
      bash scripts/extract-pinned-tree.sh "$BUNDLE/pre-slice-2.tar.gz" "$BUNDLE/pre-slice-2.commit" "$WORK/production" "$OLD_PIN"
    fi
    test "$(git -C "$WORK/production" rev-parse HEAD)" = "$OLD_PIN"
    test -z "$(git -C "$WORK/production" status --porcelain)"
    build_card "$WORK/production" production
    export THALAMUS_PRE_SLICE_2_BIN="$WORK/bin/production/ck-thalamus-harness"
    export THALAMUS_PRE_SLICE_2_ROOT="$WORK/production"
    FILTER='test(staging_fleet::fleet_terminal) | test(staging_fleet::fleet_changed)'
    ;;
  macos) FILTER='test(staging_fleet::cases::macos_) | test(daemon_shutdown::a_daemon_shutdown_) | test(a_start_leaves_paused_holders) | test(a_disable_leaves_no_held_process) | test(a_title_change_cannot_hide_a_real_pi_from_the_test_census) | test(pi_inventory::)' ;;
  *) echo 'usage: run-restart-survival.sh fleet|macos' >&2; exit 2 ;;
esac
FILTER=${MACOS_TEST_FILTER:-$FILTER}

archive_tree "$ROOT" "$(git rev-parse HEAD)" "$WORK/current"
build_card "$WORK/current" current
export THALAMUS_STAGING_MODULE_BIN="$WORK/bin/current/ck-thalamus-harness"
source "$ROOT/probes/macos-hosts/node-link.sh"
stage_node_modules "$HOSTS/pi/node_modules" "$WORK/current/pi-extension/thalamus/node_modules"
if [ "$(git -C "$WORK/next" rev-parse HEAD^ 2>/dev/null || true)" != "$(git rev-parse HEAD)" ] \
  || [ -n "$(git -C "$WORK/next" status --porcelain 2>/dev/null || true)" ]; then
  archive_tree "$ROOT" "$(git rev-parse HEAD)" "$WORK/next"
  git -C "$WORK/next" -c user.name='Placement fixture' -c user.email='fixture@example.invalid' \
    commit --allow-empty -qm 'A distinct clean build for compatible placement'
fi
build_card "$WORK/next" next
export THALAMUS_STAGING_NEXT_BIN="$WORK/bin/next/ck-thalamus-harness"

cat > "$WORK/nextest.toml" <<'TOML'
[profile.macos-restart]
slow-timeout = { period = "90s", terminate-after = 2 }
TOML
nice -n 10 cargo nextest run --locked --offline --manifest-path "$WORK/current/Cargo.toml" -p thalamus-harness-module --features restart-survival-real,test-support,runner-crash-hooks \
  --test restart_survival_real -E "$FILTER" --run-ignored all --test-threads 1 --no-fail-fast \
  --config-file "$WORK/nextest.toml" --profile macos-restart
