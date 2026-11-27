#!/bin/bash
# The serial landing gate: everything CI checks, at one commit. The measured run
# at 2f934db5c took 27 minutes on a 16-vCPU Linux build server. For parallel jobs
# with reusable build folders, run scripts/gate-parallel.sh on the development
# machine instead. Run this script from a clean checkout of exactly the commit:
#   scripts/gate.sh <full sha> <path to a subconscious checkout> [part]
# Parts: lint, tests (including Cargo-list probes), start-gap, daemon, plugins.
# Without a part it retains the serial order and LINUX_GATE_OK marker. A selected
# part prints only GATE_PART_OK <part> <sha>, never the whole-gate marker.
# The subconscious checkout supplies the test daemon pinned in Cargo.toml's
# [workspace.metadata.subc-test-daemon]. With ck motor, send it as a sibling:
#   ck motor run --vcpus 16 --memory 12 --net \
#     --sibling ~/Work/Projects/CortexKit/subconscious \
#     --cwd <checkout> -- "bash scripts/gate.sh <full sha> ../subconscious"
# Fast checks run first (formatting, every lockfile, lint), then the Windows check,
# every workspace unit and integration test, the real-daemon suite, the OpenCode
# plugin's suites and the repository probes. The last line, LINUX_GATE_OK <sha>, is
# printed only when every step passed; a landing pushes only after it.
set -u
SHA=${1:?usage: scripts/gate.sh <full sha> <subconscious repository>}
SUBC_REPO=${2:?usage: scripts/gate.sh <full sha> <subconscious repository>, sent with --sibling}
PART=${3:-all}
case "$PART" in all|lint|tests|start-gap|daemon|plugins) ;; *) echo "unknown gate part: $PART"; exit 2 ;; esac
[ "$#" -le 3 ] || { echo "too many gate arguments"; exit 2; }
[ ${#SHA} -eq 40 ] || { echo "give the full 40-character commit sha"; exit 2; }
[ "$(git rev-parse HEAD)" = "$SHA" ] || { echo "checkout is not at $SHA"; exit 1; }
[ -z "$(git status --porcelain --untracked-files=no)" ] || { echo "checkout has uncommitted changes"; exit 1; }
T=$(mktemp -d)
started=$SECONDS
step() { echo "$1 ($((SECONDS - started)) s)"; }
fail() { echo "FAILED: $1 after $((SECONDS - started)) s"; [ -f "${2:-}" ] && tail -25 "$2"; exit 1; }
lint() {
cargo fmt --all -- --check >$T/fmt 2>&1 || fail fmt $T/fmt
# Each probe workspace has its own lockfile. A new dependency added only to the root
# lockfile leaves them stale, which the ignored-test check would find only after the
# unit tests; resolving each one with --locked finds it in seconds.
for lock in probes/*/Cargo.lock; do
  cargo tree --locked --depth 0 --manifest-path "${lock%.lock}.toml" >$T/lock 2>&1 \
    || fail "stale lockfile $lock (resolve it without --locked and commit only the added entries)" $T/lock
done
cargo clippy --locked --workspace --all-targets -- -D warnings >$T/clippy 2>&1 || fail clippy $T/clippy
# tests/restart_survival_real.rs builds only with its restart-survival-real feature, so the
# lint above skips it, as the test steps below do. This lints it without running it:
# only linux-kit.sh stages the daemon and real hosts its cases need.
cargo clippy --locked -p thalamus-harness-module --tests --features restart-survival-real -- -D warnings >$T/clippy-restart 2>&1 \
  || fail "clippy with restart-survival-real" $T/clippy-restart
step "fmt and clippy passed"
# Thalamus must also build for Windows. These crates check clean for the GNU target,
# which the build server has installed; the OpenCode, Pi, Claude Code and Codex host
# crates don't yet (.cortexkit/internal-docs/investigations/windows-portability.md).
cargo check --locked --all-targets --target x86_64-pc-windows-gnu \
  -p thalamus-high-water \
  >$T/windows 2>&1 || fail "windows check" $T/windows
step "windows check passed"
}
unit_tests() {
# --tests adds every crate's integration tests (sample-set checksums, the gateway's
# forwarding and wire-shape tests). Nothing else runs them: land.sh on the Mac runs only
# the ignored real-daemon suite. Targets that need an extra feature are skipped, not refused.
cargo test --locked --workspace --lib --bins --tests >$T/unit 2>&1 || { grep -E '^---- |panicked at' $T/unit | head; fail "unit and integration tests" $T/unit; }
grep -E '^test result' $T/unit | awk '{p+=$4; f+=$6} END {print "unit and integration tests: " p " passed, " f " failed"}'
step "unit and integration tests passed"
}
start_gap() {
# One holder case needs a hold point that is compiled into the keeper only for tests (the
# `keeper-test-seams` feature builds it into the module image the test launches; no other
# step does). It makes the keeper wait after it lets its host run and before it
# acknowledges the start, so the test can end the keeper in exactly that gap and check
# that no host is left running. The count is checked so a renamed test can't make this
# step pass by running nothing.
cargo test --locked -p thalamus-harness-module --features keeper-test-seams --test host_supervisor -- \
  holders::a_keeper_lost_before_its_start_acknowledgement_leaves_no_host_running >$T/seam 2>&1 \
  || { grep -E '^---- |panicked at' $T/seam | head; fail "holder start-gap case" $T/seam; }
grep -q '^test result: ok. 1 passed' $T/seam || fail "holder start-gap case did not run" $T/seam
step "holder start-gap case passed"
}
daemon() {
# The real-daemon suite: every integration test, ignored ones included, of each crate with
# tests/real_daemon_e2e.rs, against the subconscious commit Cargo.toml pins. It runs here,
# not on the Mac, so the Mac only builds and signs the harness binary for deployment. The
# pinned tree is extracted from the sibling repository and given a private git directory
# that borrows its objects, so the test rig sees the pinned HEAD without touching the
# sibling.
pin=$(python3 -c 'import tomllib; print(tomllib.load(open("Cargo.toml", "rb"))["workspace"]["metadata"]["subc-test-daemon"]["rev"])')
[ "$(git -C "$SUBC_REPO" rev-parse "$pin^{commit}" 2>/dev/null)" = "$pin" ] || fail "pinned daemon $pin is not in $SUBC_REPO"
sub=$T/sub; mkdir -p "$sub"
git -C "$SUBC_REPO" archive "$pin" | tar -x -C "$sub" || fail "extracting daemon $pin"
git -C "$sub" init -q \
  && git -C "$SUBC_REPO" rev-parse --path-format=absolute --git-path objects > "$sub/.git/objects/info/alternates" \
  && git -C "$sub" update-ref --no-deref HEAD "$pin" || fail "preparing daemon checkout"
# The build server keeps cargo offline and prefetches only the lockfiles in the checkout
# it was sent, so the extracted daemon tree's crates may be missing on a fresh server.
# Fetch them here; the gate runs with network access for this.
(cd "$sub" && CARGO_NET_OFFLINE=false cargo fetch --locked >/dev/null) || fail "fetching daemon $pin dependencies"
rd=(); for f in crates/*/tests/real_daemon_e2e.rs; do p=${f#crates/}; rd+=(-p "${p%%/*}"); done
THALAMUS_SUBCONSCIOUS_ROOT=$sub cargo nextest run --locked "${rd[@]}" -E 'kind(test)' --run-ignored=all --no-fail-fast >$T/daemon 2>&1 \
  || { grep -E 'FAIL|Summary' $T/daemon | tail; fail "real-daemon suite" $T/daemon; }
grep -E 'Summary' $T/daemon | tail -1
# This case opts in through test-support; leave the ordinary integration slice on the shipping surface.
THALAMUS_SUBCONSCIOUS_ROOT=$sub cargo nextest run --locked -p thalamus-harness-module --features test-support \
  --test real_daemon_e2e --run-ignored only \
  -E 'test(=live_upgrade::real_daemon_in_place_upgrade_resumes_runner_process_and_session) | test(=live_upgrade::real_daemon_in_place_upgrade_resumes_runner_with_containment_carry)' >$T/daemon-upgrade 2>&1 \
  || { grep -E 'FAIL|Summary' $T/daemon-upgrade | tail; fail "real-daemon in-place upgrade" $T/daemon-upgrade; }
grep -E 'Summary' $T/daemon-upgrade | tail -1
step "real-daemon suite passed"
}
plugins() {
# The Pi extension's render tests import Pi itself, and both host plugins' type checks
# read their host's published types, all exact-pinned dev dependencies; install them
# from each committed lockfile first, without running any package scripts.
for pkg in pi-extension/thalamus opencode2-plugin/thalamus; do
  npm ci --ignore-scripts --no-audit --no-fund --prefix $pkg >$T/npm 2>&1 \
    || fail "$pkg npm ci" $T/npm
done
# The host plugins are TypeScript that their hosts load as it is, with nothing compiled;
# the type check is what catches a host API change or a wrong wire field type here
# instead of in a running head.
for pkg in pi-extension/thalamus opencode2-plugin/thalamus; do
  npm run --silent --prefix $pkg typecheck >$T/tsc 2>&1 || fail "$pkg typecheck" $T/tsc
done
echo "typecheck: pi-extension and opencode2-plugin passed"
# Every Node suite CI lists (Pi extension, Claude reminder helpers), read
# from ci.yml so the list stays in one place.
grep -oE 'node --test .*' .github/workflows/ci.yml | sort -u > $T/nodesuites
while read -r cmd; do
  bash -c "$cmd" >$T/node 2>&1 || fail "$cmd" $T/node
done < $T/nodesuites
echo "node suites: $(wc -l < $T/nodesuites | tr -d ' ') passed"
}
repository_probes() {
# pin_reachability fetches from GitHub, which offline build-server jobs can't reach;
# land.sh runs it on the Mac.
for check in ckdev_test_names ignored_unit_tests file_sizes no_duplicate_subc; do
  python3 probes/$check.py >$T/$check 2>&1 || fail $check $T/$check
done
}
probe_unit_tests() {
# CI is off, so the gate runs the probe unit tests CI lists, from ci.yml itself so the list
# stays in one place. pin_reachability fetches from GitHub; land.sh runs it on the Mac.
grep -oE 'python3 -m unittest .*' .github/workflows/ci.yml | grep -v pin_reachability | sort -u > $T/unittests
while read -r cmd; do
  bash -c "$cmd" >$T/unittest 2>&1 || fail "$cmd" $T/unittest
done < $T/unittests
echo "probe unit tests: $(wc -l < $T/unittests | tr -d ' ') suites passed"
}
case "$PART" in
all)
  lint
  unit_tests
  start_gap
  daemon
  plugins
  repository_probes
  probe_unit_tests
  step "plugin and probes passed"
  echo "LINUX_GATE_OK $SHA"
  ;;
lint) lint ;;
tests) unit_tests; repository_probes; step "repository probes passed" ;;
start-gap) start_gap ;;
daemon) daemon ;;
plugins) plugins; probe_unit_tests; step "plugin suites and probe unit tests passed" ;;
esac
if [ "$PART" != all ]; then
  echo "GATE_PART_OK $PART $SHA"
fi
