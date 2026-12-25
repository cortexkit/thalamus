#!/usr/bin/env bash
set -euo pipefail
umask 077
export TMPDIR="${TMPDIR:-/tmp}"

# Workers run named published case bodies; the repository owner runs the full kit
# after merging their changes. Positional binary paths belong only to that full run.
if [[ -n ${KIT_CASES:-} ]]; then
    if [[ $# != 0 ]]; then
        echo "Filtered mode uses KIT_CASES and accepts no positional arguments" >&2
        exit 2
    fi
    exec bash "$(dirname "$0")/filtered-kit.sh"
fi

# KIT_HOST=claude-code runs the kit's sessions on Claude Code, so HOST_BINARY
# must be a supported Claude Code release instead of OpenCode.
if [[ $# -lt 2 || $# -gt 3 || $(uname -s) != Linux ]]; then
    echo "Usage (Linux only): PI_BIN=PI_BINARY [KIT_HOST=claude-code] $0 SUBCONSCIOUS_REPOSITORY HOST_BINARY [DAEMON_PIN]" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$root"
repository="$(cd "$1" && pwd)"
host_binary="$(realpath "$2")"
export KIT_HOST="${KIT_HOST:-opencode2}"
case "$KIT_HOST" in
opencode2)
    export THALAMUS_OPENCODE2_BIN="$host_binary"
    opencode_version=$("$host_binary" --version)
    case "$opencode_version" in
        'opencode v2.3.2'|'opencode v2.4.1'|'opencode v2.4.2'|'opencode v2.4.3'|'opencode v2.4.4'|'opencode v2.4.5'|'opencode v2.4.6'|'opencode v2.5.0'|'opencode v2.5.1'|'opencode v2.6.0'|'opencode v2.6.1'|'opencode v2.6.2'|'opencode v2.6.3'|'opencode v2.6.4'|'opencode v2.6.5'|'opencode v2.6.6'|'opencode v2.6.7') ;;
        *) echo "Expected OpenCode 2.3.2, 2.4.1, 2.4.2, 2.4.3, 2.4.4, 2.4.5, 2.4.6, 2.5.0, 2.5.1, 2.6.0, 2.6.1, 2.6.2, 2.6.3, 2.6.4, 2.6.5, 2.6.6 or 2.6.7: $host_binary" >&2; exit 2 ;;
    esac
    real_tests='test(/^runner::tests_opencode2_real::/) and not test(/::(long_session_cost::|opencode2_turn_cost_at_1k_and_150k_messages$|opencode2_turn_cost_by_turns_taken$|opencode2_unasked_step_cost_by_window_size$|opencode2_server_cost_by_concurrent_capped_sessions$)/)'
    real_label=OpenCode
    ;;
claude-code)
    export THALAMUS_CLAUDE_CODE_BIN="$host_binary"
    case $("$host_binary" --version) in
        '2.1.358 (Claude Code)') rollback_version=2.1.357 ;;
        '2.1.357 (Claude Code)') rollback_version=2.1.356 ;;
        '2.1.356 (Claude Code)') rollback_version=2.1.355 ;;
        '2.1.355 (Claude Code)') rollback_version=2.1.354 ;;
        '2.1.354 (Claude Code)') rollback_version=2.1.353 ;;
        '2.1.353 (Claude Code)') rollback_version=2.1.352 ;;
        '2.1.352 (Claude Code)') rollback_version=2.1.351 ;;
        '2.1.351 (Claude Code)') rollback_version=2.1.350 ;;
        '2.1.350 (Claude Code)') rollback_version=2.1.349 ;;
        '2.1.349 (Claude Code)') rollback_version=2.1.348 ;;
        '2.1.348 (Claude Code)') rollback_version=2.1.347 ;;
        '2.1.347 (Claude Code)') rollback_version=2.1.346 ;;
        '2.1.346 (Claude Code)') rollback_version=2.1.341 ;;
        '2.1.341 (Claude Code)') rollback_version=2.1.337 ;;
        '2.1.337 (Claude Code)') rollback_version=2.1.336 ;;
        '2.1.336 (Claude Code)') rollback_version=2.1.335 ;;
        '2.1.335 (Claude Code)') rollback_version=2.1.332 ;;
        '2.1.332 (Claude Code)') rollback_version=2.1.331 ;;
        *) echo "Expected Claude Code 2.1.358, 2.1.357, 2.1.356, 2.1.355, 2.1.354, 2.1.353, 2.1.352, 2.1.351, 2.1.350, 2.1.349, 2.1.348, 2.1.347, 2.1.346, 2.1.341, 2.1.337, 2.1.336, 2.1.335 or 2.1.332: $host_binary" >&2; exit 2 ;;
    esac
    real_tests='test(/^runner::tests_claude_code_real::/) and not test(/::real_claude_code_renders_a_view_mid_tool_loop_on_a_live_model$/)'
    real_label=Claude-Code
    ;;
*)
    echo "KIT_HOST=$KIT_HOST: name opencode2 or claude-code" >&2
    exit 2
    ;;
esac
pin="$(python3 - "$root/Cargo.toml" <<'PY'
import sys, tomllib
with open(sys.argv[1], 'rb') as f:
    print(tomllib.load(f)['workspace']['metadata']['subc-test-daemon']['rev'])
PY
)"
if [[ ${3:-$pin} != "$pin" ]]; then
    echo "Requested daemon pin $3 disagrees with Cargo.toml: $pin" >&2
    exit 2
fi
[[ $(git -C "$repository" rev-parse "$pin^{commit}") == "$pin" ]]
# The restart-survival step also runs real Pi and Claude Code. Both are checked here, so a
# missing one stops the script before the kit's long run instead of after it. The Claude
# Code fetch script verifies each archive and needs the network only when the binary isn't
# staged yet.
pi_version="$(python3 - "$root/pi-extension/thalamus/package.json" <<'PY'
import json, sys
with open(sys.argv[1]) as manifest:
    print(json.load(manifest)['devDependencies']['@earendil-works/pi-coding-agent'])
PY
)"
if [[ -z ${PI_BIN:-} ]]; then
    echo "Set PI_BIN to Pi $pi_version (pi-extension/thalamus/node_modules/.bin/pi after npm ci)" >&2
    exit 2
fi
PI_BIN="$(realpath "$PI_BIN")"
export PI_BIN
[[ $("$PI_BIN" --version) == "$pi_version" ]]
if [[ $KIT_HOST == claude-code ]]; then
    rollback_dir="$root/target/claude-code-linux-$rollback_version"
    bash "$root/probes/claude-code-linux/fetch.sh" "$rollback_dir" "$rollback_version"
    export THALAMUS_CC_MID_TURN_RESUME_BIN="$rollback_dir/claude"
    opencode_version=${KIT_OPENCODE_VERSION:-2.5.1}
    opencode_dir="$root/target/opencode-linux-$opencode_version"
    bash "$root/probes/opencode-linux/fetch.sh" "$opencode_dir" "$opencode_version"
    THALAMUS_OPENCODE2_BIN="$opencode_dir/opencode"
    export THALAMUS_OPENCODE2_BIN
else
    claude_code_dir="$root/target/claude-code-linux-2.1.358"
    bash "$root/probes/claude-code-linux/fetch.sh" "$claude_code_dir"
    export THALAMUS_CLAUDE_CODE_BIN="$claude_code_dir/claude"
fi
export RUSTC_WRAPPER='' CARGO_BUILD_RUSTC_WRAPPER=''
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target/linux-kit}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR="$(cd "$CARGO_TARGET_DIR" && pwd)"
jobs=${LINUX_KIT_JOBS:-16}
evidence="${LINUX_KIT_EVIDENCE:-$root/target/evidence/linux-kit-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$evidence"
evidence="$(cd "$evidence" && pwd)"
export LINUX_KIT_EVIDENCE="$evidence"
if [[ ${KIT_RESOURCE_WATCHDOG_PID:-} != "$PPID" ]]; then
    exec python3 "$root/probes/linux_resource_watchdog.py" --log "$evidence/resource.log" \
        --case linux-kit -- bash "$root/probes/harness-llm-runner-conformance/linux-kit.sh" "$@"
fi
export CONFORMANCE_REPORT="$evidence/kit-report.txt"
work="$(mktemp -d "${TMPDIR:?}/linux-kit.XXXXXX")"
monitor_pid=''
cleanup() {
    if [[ -n $monitor_pid ]]; then
        kill "$monitor_pid" 2>/dev/null || true
        wait "$monitor_pid" 2>/dev/null || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT
if [[ $KIT_HOST == opencode2 ]]; then
    case "$opencode_version" in
        'opencode v2.6.0'|'opencode v2.6.1'|'opencode v2.6.2'|'opencode v2.6.3'|'opencode v2.6.4'|'opencode v2.6.5'|'opencode v2.6.6'|'opencode v2.6.7') compare_version=2.5.1 ;;
        'opencode v2.5.1') compare_version=2.5.0 ;;
        'opencode v2.5.0') compare_version=2.4.6 ;;
        'opencode v2.4.6') compare_version=2.4.5 ;;
        'opencode v2.4.5') compare_version=2.4.6 ;;
        'opencode v2.4.4') compare_version=2.4.5 ;;
        *) real_tests+=' and not test(/::binary_versions::/)' ;;
    esac
    if [[ -n ${compare_version:-} && -z ${THALAMUS_OPENCODE2_COMPARE_BIN:-} ]]; then
        bash "$root/probes/opencode-linux/fetch.sh" "$work/opencode-compare" "$compare_version"
        export THALAMUS_OPENCODE2_COMPARE_BIN="$work/opencode-compare/opencode"
    fi
    if [[ -n ${compare_version:-} ]]; then
        other=$("$THALAMUS_OPENCODE2_COMPARE_BIN" --version)
        case "$opencode_version:$other" in
            'opencode v2.4.5:opencode v2.4.6'|'opencode v2.4.6:opencode v2.4.5') ;;
            *) real_tests+=' and not test(=runner::tests_opencode2_real::binary_versions::real_opencode2_responses_adds_only_status_to_a_replayed_tool_call)' ;;
        esac
        case "$opencode_version:$other" in
            'opencode v2.4.6:opencode v2.5.0'|'opencode v2.5.0:opencode v2.4.6'|\
            'opencode v2.5.0:opencode v2.5.1'|'opencode v2.5.1:opencode v2.5.0'|\
            'opencode v2.5.1:opencode v2.6.0'|'opencode v2.6.0:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.1'|'opencode v2.6.1:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.2'|'opencode v2.6.2:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.3'|'opencode v2.6.3:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.4'|'opencode v2.6.4:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.5'|'opencode v2.6.5:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.6'|'opencode v2.6.6:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.7'|'opencode v2.6.7:opencode v2.5.1'|\
            'opencode v2.6.1:opencode v2.6.2'|'opencode v2.6.2:opencode v2.6.1'|\
            'opencode v2.6.2:opencode v2.6.3'|'opencode v2.6.3:opencode v2.6.2'|\
            'opencode v2.6.3:opencode v2.6.4'|'opencode v2.6.4:opencode v2.6.3'|\
            'opencode v2.6.4:opencode v2.6.5'|'opencode v2.6.5:opencode v2.6.4'|\
            'opencode v2.6.5:opencode v2.6.6'|'opencode v2.6.6:opencode v2.6.5'|\
            'opencode v2.6.6:opencode v2.6.7'|'opencode v2.6.7:opencode v2.6.6') ;;
            *) real_tests+=' and not test(=runner::tests_opencode2_real::binary_versions::real_opencode2_responses_replays_tool_calls_without_changing_request_bytes)' ;;
        esac
        case "$opencode_version:$other" in
            'opencode v2.5.1:opencode v2.6.0'|'opencode v2.6.0:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.1'|'opencode v2.6.1:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.2'|'opencode v2.6.2:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.3'|'opencode v2.6.3:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.4'|'opencode v2.6.4:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.5'|'opencode v2.6.5:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.6'|'opencode v2.6.6:opencode v2.5.1'|\
            'opencode v2.5.1:opencode v2.6.7'|'opencode v2.6.7:opencode v2.5.1') ;;
            *) real_tests+=' and not test(=runner::tests_opencode2_real::binary_versions::real_opencode2_responses_image_rollback_changes_only_default_detail)' ;;
        esac
    fi
fi
export THALAMUS_CONFORMANCE_SCRATCH="$work/scratch"
export THALAMUS_CONFORMANCE_PROGRESS=1
sub="$work/sub"
mkdir -p "$sub"
git -C "$repository" archive "$pin" | tar -x -C "$sub"
# The adapter checks Git HEAD as well as source contents. A private Git directory
# borrows read-only objects without changing the attached repository's HEAD.
git -C "$sub" init --quiet
git -C "$repository" rev-parse --path-format=absolute --git-path objects > "$sub/.git/objects/info/alternates"
git -C "$sub" update-ref --no-deref HEAD "$pin"
export THALAMUS_SUBCONSCIOUS_ROOT="$sub"
{
    printf 'Runner revision: '; git rev-parse HEAD
    printf 'Daemon revision: '; git -C "$sub" rev-parse HEAD
    printf 'OpenCode: '; "$THALAMUS_OPENCODE2_BIN" --version
    sha256sum "$THALAMUS_OPENCODE2_BIN"
    printf 'Pi: '; "$PI_BIN" --version
    printf 'Claude Code: '; "$THALAMUS_CLAUDE_CODE_BIN" --version
    sha256sum "$THALAMUS_CLAUDE_CODE_BIN"
    rustc --version
    cargo --version
    python3 --version
    uname -sm
} | tee "$evidence/versions.txt"
echo "Evidence: $evidence"
cargo build --locked --manifest-path "$sub/Cargo.toml" --bin ck-subc --bin ck-bus \
    --target-dir "$CARGO_TARGET_DIR/daemon-$pin" -j "$jobs" \
    --message-format=json-render-diagnostics > "$evidence/daemon-build.jsonl" \
    2> >(tee "$evidence/daemon-build.log" >&2)
CK_SUBC_BIN="$(python3 - "$evidence/daemon-build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    print(next(m['executable'] for m in map(json.loads, f)
               if m.get('reason') == 'compiler-artifact'
               and m.get('target', {}).get('name') == 'ck-subc' and m.get('executable')))
PY
)"
export CK_SUBC_BIN
CK_BUS_BIN="$(python3 - "$evidence/daemon-build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    print(next(m['executable'] for m in map(json.loads, source)
               if m.get('reason') == 'compiler-artifact'
               and m.get('target', {}).get('name') == 'ck-bus' and m.get('executable')))
PY
)"
export CK_BUS_BIN
probe="$root/probes/harness-llm-runner-conformance"
python3 - "$THALAMUS_CONFORMANCE_SCRATCH" "$work/before.json" <<'PY'
import json, pathlib, sys
pathlib.Path(sys.argv[2]).write_text(json.dumps([str(p) for p in pathlib.Path(sys.argv[1]).glob('run-*')]))
PY
{
exec python3 -u - "$THALAMUS_CONFORMANCE_SCRATCH" "$evidence/inflight" "$work/monitor.stop" <<'PY'
import datetime, pathlib, shutil, sys, time
scratch, destination, stop = map(pathlib.Path, sys.argv[1:])
start = time.monotonic()
last_dump = 0
while not stop.exists():
    elapsed = int(time.monotonic() - start)
    stamp = datetime.datetime.now(datetime.timezone.utc).isoformat()
    print(f'KIT_HEARTBEAT {stamp} elapsed={elapsed}s')
    logs = []
    for p in scratch.rglob('*'):
        try:
            if not p.is_file() or p.is_symlink():
                continue
            # These are live snapshots, not transactionally consistent databases.
            if p.suffix not in ('.log', '.stderr', '.json'):
                continue
            if p.suffix == '.json' and p.stat().st_size > 5_000_000:
                continue
            target = destination / p.relative_to(scratch)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(p, target)
            if p.suffix in ('.log', '.stderr'):
                logs.append(p)
        except (FileNotFoundError, PermissionError):
            pass
    if elapsed - last_dump >= 180:
        last_dump = elapsed
        try:
            for p in sorted(logs, key=lambda p: p.stat().st_mtime)[-3:]:
                print(f'KIT_LOG_TAIL {stamp} {p.relative_to(scratch)}')
                print('\n'.join(p.read_bytes()[-12000:].decode(errors='replace').splitlines()[-30:]))
        except FileNotFoundError:
            pass
    sys.stdout.flush()
    time.sleep(15)
PY
} > >(tee "$evidence/heartbeat.log") 2>&1 &
monitor_pid=$!
set +e
cargo test --locked --manifest-path "$probe/Cargo.toml" -j "$jobs" \
    --test live real_runner_conformance -- --ignored --exact --nocapture \
    --test-threads=1 2>&1 | tee "$evidence/kit.log"
kit_status=${PIPESTATUS[0]}
touch "$work/monitor.stop"
wait "$monitor_pid"
monitor_pid=''
python3 - "$CONFORMANCE_REPORT" "$evidence/counts.json" <<'PY'
import collections, json, pathlib, sys
report = pathlib.Path(sys.argv[1])
if not report.is_file():
    sys.exit('Kit did not produce a report; see kit.log')
counts = collections.Counter(line.split()[0] for line in report.read_text().splitlines() if line.strip())
counts = {key: counts[key] for key in ('PASS', 'FAIL', 'SKIP', 'N/A')}
pathlib.Path(sys.argv[2]).write_text(json.dumps(counts, indent=2) + '\n')
print('Kit: ' + ', '.join(f'{n} {key}' for key, n in counts.items()))
if not sum(counts.values()) or counts['FAIL']:
    sys.exit(1)
PY
counts_status=$?
set -e
# Only move scratch created by this invocation; never remove another run's data.
python3 - "$THALAMUS_CONFORMANCE_SCRATCH" "$work/before.json" "$evidence" <<'PY'
import json, pathlib, shutil, sys
before = set(json.loads(pathlib.Path(sys.argv[2]).read_text()))
for p in pathlib.Path(sys.argv[1]).glob('run-*'):
    if str(p) not in before:
        shutil.move(str(p), str(pathlib.Path(sys.argv[3]) / p.name))
PY
set +e
# Run the selected host's loopback correctness tests. The holder must have the same
# test seams as the library, including the hooks used by the not-delivered cases.
(
    cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness -j "$jobs" &&
        THALAMUS_TEST_HOLDER_IMAGE="$CARGO_TARGET_DIR/debug/ck-thalamus-harness" \
        cargo nextest run --locked -p thalamus-harness-module --features test-support \
            --lib -j "$jobs" --run-ignored only --no-capture --test-threads 8 -E "$real_tests"
) 2>&1 | tee "$evidence/real-${real_label,,}.log"
real_status=${PIPESTATUS[0]}
# The restart-survival cases (crates/thalamus-harness-module/tests/restart_survival_real.rs),
# one at a time: each runs the module under its own daemon, the pin built above, with the
# real OpenCode 2, Claude Code and Pi checked at the top. This includes daemon_shutdown's
# checks that servers and helper processes are gone after daemon shutdown.
# Only this step enables restart-survival-real.
# Its budget covers building the test and every case; past it,
# timeout stops the run and the step's status is 124.
restart_budget=${LINUX_KIT_RESTART_SURVIVAL_BUDGET:-60m}
THALAMUS_SUBCONSCIOUS_BIN="$CK_SUBC_BIN" timeout --kill-after=1m "$restart_budget" \
    cargo test --locked -p thalamus-harness-module -j "$jobs" \
    --features restart-survival-real --test restart_survival_real -- \
    --include-ignored --nocapture --test-threads=1 \
    2>&1 | tee "$evidence/restart-survival.log"
restart_status=${PIPESTATUS[0]}
set -e
printf 'Exit statuses: kit=%s counts=%s real-%s=%s restart-survival=%s\n' \
    "$kit_status" "$counts_status" "$real_label" "$real_status" "$restart_status" | tee "$evidence/status.txt"
echo "Evidence retained under $evidence (copy it out before an ephemeral job is removed)."
if (( kit_status != 0 || counts_status != 0 || real_status != 0 || restart_status != 0 )); then
    exit 1
fi
