#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# != 2 || $(uname -s) != Linux ]]; then
    echo "Usage (Linux only): $0 MAGIC_CONTEXT_REPOSITORY_OR_BUNDLE CONTEXT_V103_FIXTURE" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")/.." && pwd)"
source="$(realpath "$1")"
fixture="$(realpath "$2")"
cd "$root"
probe="$root/probes/harness-llm-runner-conformance"
evidence="${MC_LIVE_EVIDENCE:-$root/.cortexkit/internal-docs/investigations/live-mc-linux-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$evidence"
evidence="$(cd "$evidence" && pwd)"
export MC_LIVE_EVIDENCE="$evidence"
if [[ ${KIT_RESOURCE_WATCHDOG_PID:-} != "$PPID" ]]; then
    exec python3 "$root/probes/linux_resource_watchdog.py" --log "$evidence/resource.log" \
        --case live-mc-setup -- bash "$root/probes/live-mc-linux.sh" "$source" "$fixture"
fi
export RUSTC_WRAPPER='' CARGO_BUILD_RUSTC_WRAPPER=''
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target/live-mc-linux}"
mkdir -p "$CARGO_TARGET_DIR"
CARGO_TARGET_DIR="$(cd "$CARGO_TARGET_DIR" && pwd)"
jobs=${LINUX_MC_JOBS:-12}
work="$(mktemp -d "${TMPDIR:?}/live-mc-linux.XXXXXX")"
trap 'rm -rf "$work"' EXIT
# Remote checkout ancestors can have another UID; daemon credentials require an
# entirely trusted ancestor chain, so runtime state belongs under private TMPDIR.
export THALAMUS_CONFORMANCE_SCRATCH="$work/scratch"

# Read the same pins the test enforces, so setup cannot silently use another build.
readarray -t pins < <(python3 - "$probe/tests/support/mc_rig.rs" "$root/Cargo.toml" <<'PY'
import pathlib, re, sys, tomllib
rig = pathlib.Path(sys.argv[1]).read_text()
for name in ('MC_REVISION', 'MC_FENCES', 'MC_FIXTURE_SHA256', 'MC_VERSION'):
    print(re.search(r'pub const ' + name + r': &str =\s*"([^"]+)";', rig)[1])
with open(sys.argv[2], 'rb') as source:
    daemon = tomllib.load(source)['workspace']['metadata']['subc-test-daemon']
assert re.search(r'pub const SUBC_REVISION: &str = "([^"]+)";', rig)[1] == daemon['rev']
print(daemon['rev'])
print('https://github.com/' + daemon['repository'] + '.git')
PY
)
[[ ${#pins[@]} == 6 ]]
mc_pin="${pins[0]}"
mc_version="${pins[3]}"
sub_pin="${pins[4]}"
printf '%s  %s\n' "${pins[2]}" "$fixture" | sha256sum --check
cp "$fixture" "$work/context-v103.db"
export CK_MC_CONTEXT_FIXTURE="$work/context-v103.db"
printf '%s  %s\n' "${pins[2]}" "$CK_MC_CONTEXT_FIXTURE" | sha256sum --check

# Both checkouts are job-private; fetches and builds never write into the supplied repository or bundle.
# Fetch the pin explicitly: a valid bundle may advertise only remote-tracking refs.
git init --quiet "$work/mc"
git -C "$work/mc" fetch --quiet --no-tags "$source" "$mc_pin"
git -C "$work/mc" checkout --quiet --detach FETCH_HEAD
[[ $(git -C "$work/mc" rev-parse HEAD) == "$mc_pin" ]]
git clone --quiet --filter=blob:none --no-checkout "${pins[5]}" "$work/sub"
git -C "$work/sub" checkout --quiet --detach "$sub_pin"
export THALAMUS_SUBCONSCIOUS_ROOT="$work/sub"
{
    printf 'Runner revision: '; git rev-parse HEAD
    printf 'Magic Context revision: '; git -C "$work/mc" rev-parse HEAD
    printf 'Daemon revision: '; git -C "$work/sub" rev-parse HEAD
    sha256sum "$fixture"
    rustc --version
    cargo --version
    python3 --version
    nats-server --version
    uname -sm
} | tee "$evidence/versions.txt"
echo "Evidence: $evidence"

MC_BUILD_SHA="$mc_pin" cargo build --locked --release --manifest-path "$work/mc/Cargo.toml" \
    --bin ck-mc --target-dir "$CARGO_TARGET_DIR/mc-$mc_pin" -j "$jobs" \
    --message-format=json-render-diagnostics > "$evidence/mc-build.jsonl" \
    2> >(tee "$evidence/mc-build.log" >&2)
export CK_MC_BIN="$CARGO_TARGET_DIR/mc-$mc_pin/release/ck-mc"
[[ $("$CK_MC_BIN" --version) == "$mc_version ($mc_pin)" ]]
[[ $("$CK_MC_BIN" --print-fences) == "${pins[1]}" ]]
{
    "$CK_MC_BIN" --version
    "$CK_MC_BIN" --print-fences
} | tee -a "$evidence/versions.txt"

# The test verifies the daemon binary's enclosing checkout, as well as its revision.
cargo build --locked --manifest-path "$work/sub/Cargo.toml" --bin ck-subc --bin ck-bus \
    --target-dir "$work/sub/target" -j "$jobs" > "$evidence/daemon-build.log" \
    2> >(tee -a "$evidence/daemon-build.log" >&2)
export CK_SUBC_BIN="$work/sub/target/debug/ck-subc"
export CK_BUS_BIN="$work/sub/target/debug/ck-bus"
"$root/probes/opencode-linux/fetch.sh" "$work/opencode"
# A killed harness cannot run its host shutdown hook. Reuse the private scaling
# launcher's child ownership: it stops only the stock OpenCode child it started
# when the launching harness exits, including the intentional mid-session restart.
python3 - "$root/probes/opencode-scaling/owner-watch.sh" "$work" <<'PY'
import pathlib, shlex, sys
watcher, work = map(pathlib.Path, sys.argv[1:])
launcher = work / 'opencode-owned'
launcher.write_text('#!/bin/sh\nexec sh ' + shlex.quote(str(watcher)) + ' "$PPID" '
                    + shlex.quote(str(work)) + ' ' + shlex.quote(str(work / 'opencode/opencode'))
                    + ' "$@"\n')
launcher.chmod(0o700)
PY
export THALAMUS_OPENCODE_BINS="$work/opencode-owned"
# A full run, not the optional fold-only diagnostic, is this lane's verdict.
unset MC_LIVE_FOLD_ONLY
set +e
# LIVE_MC_TEST picks the scenario: the default compaction run, or
# live_head_move_with_magic_context (also needs MC_MOVE_SEED, Magic Context's fixture folder).
cargo test --locked --manifest-path "$probe/Cargo.toml" -j "$jobs" \
    --test compaction_live "${LIVE_MC_TEST:-live_compaction_with_magic_context}" -- \
    --ignored --exact --nocapture --test-threads=1 2>&1 | tee "$evidence/live.log"
status=${PIPESTATUS[0]}
set -e

python3 - "$evidence" "$status" <<'PY'
import pathlib, sys
report = pathlib.Path(sys.argv[1]) / 'opencode-0-report.md'
if report.exists():
    print(report.read_text())
elif sys.argv[2] == '0':
    sys.exit('live test exited successfully without its checklist report')
PY

# The watchdog is a subreaper, so even an orphaned server stays in this job's
# ownership tree. Inspect only that tree and report leaks; never signal saved PIDs.
set +e
python3 - "$root/probes" "$evidence" <<'PY'
import json, os, pathlib, sys, time
sys.path.insert(0, sys.argv[1])
from linux_resource_watchdog import descendants, process_table
root = int(os.environ['KIT_RESOURCE_WATCHDOG_PID'])
left = []
for attempt in range(40):
    table = process_table(pathlib.Path('/proc'), os.sysconf('SC_PAGE_SIZE'))
    left = []
    for process in descendants(table, root):
        try:
            argv = pathlib.Path(f'/proc/{process.pid}/cmdline').read_bytes().split(b'\0')
        except (FileNotFoundError, ProcessLookupError):
            continue
        name = pathlib.Path(os.fsdecode(argv[0])).name if argv else ''
        if name.startswith(('ckdev-', 'opencode', 'ck-subc', 'ck-bus', 'ck-mc',
                            'ck-thalamus-harness', 'conformance-provider', 'nats-server')):
            left.append({'pid': process.pid, 'name': name})
    if not left:
        break
    time.sleep(.25)
result = {'remaining_owned_runtime_processes': left}
text = 'LIVE_MC_TEARDOWN ' + json.dumps(result, sort_keys=True)
print(text)
(pathlib.Path(sys.argv[2]) / 'teardown.json').write_text(json.dumps(result, indent=2) + '\n')
sys.exit(1 if left else 0)
PY
teardown_status=$?
set -e
printf 'live test exit status: %s; teardown exit status: %s\n' "$status" "$teardown_status" \
    | tee "$evidence/status.txt"

# The private runtime tree is removed by the EXIT trap. Print diagnostic lines
# before cleanup; the build server returns output, not the files it produced.
python3 - "$evidence" "$status" "$teardown_status" <<'PY'
import base64, collections, gzip, json, pathlib, re, sys
evidence = pathlib.Path(sys.argv[1])
live = (evidence / 'live.log').read_text(errors='replace')
roots = [pathlib.Path(p) for p in re.findall(r'private run folder (.+)', live)]
failed = sys.argv[2:] != ['0', '0']
out = []
setup_attempts = collections.defaultdict(list)
setup_rpc = collections.Counter()
holds = {}
mc_lines = []
for root in roots:
    logs = sorted(p for p in root.rglob('*') if p.is_file()
                  and ('.log' in p.name or 'logs' in p.relative_to(root).parts))
    for path in logs:
        lines = path.read_text(errors='replace').splitlines()
        out.append(f'KEPT_LOG {path.relative_to(root)}: {len(lines)} lines')
        for number, line in enumerate(lines, 1):
            if 'COMPACTION_SETUP_RPC_DISPATCH' in line:
                fields = dict(re.findall(r'\b(lineage|request_id)=([^\s]+)', line))
                if set(fields) == {'lineage', 'request_id'}:
                    setup_rpc[(fields['lineage'], fields['request_id'])] += 1
                else:
                    out.append(f'SETUP_EVIDENCE_UNPARSEABLE {path.relative_to(root)}:{number}: {line}')
            if 'SESSION_LOCK_HOLD' in line:
                fields = dict(re.findall(r'\b(held_from|held_line|hold_us)=([^\s]+)', line))
                if set(fields) == {'held_from', 'held_line', 'hold_us'}:
                    site = fields['held_from'] + ':' + fields['held_line']
                    holds[site] = max(holds.get(site, 0), int(fields['hold_us']))
            if 'sending durable Setup intent' in line:
                fields = dict(re.findall(r'\b(session|lineage|request_id)=([^\s]+)', line))
                if set(fields) == {'session', 'lineage', 'request_id'}:
                    setup_attempts[(fields['session'], fields['lineage'])].append(fields['request_id'])
                else:
                    out.append(f'SETUP_EVIDENCE_UNPARSEABLE {path.relative_to(root)}:{number}: {line}')
            if 'magic-context' in path.parts:
                mc_lines.append(f'{path.relative_to(root)}:{number}: {line}')
        out.extend(line for line in lines if re.search(r'\b(?:WARN|ERROR|SESSION_LOCK_HOLD|SESSION_LOCK_BUSY|THALAMUS_CUT_WAIT|native cut declined)\b', line, re.I))
        if failed:
            out.append(f'LAST_80 {path.relative_to(root)}')
            out.extend(lines[-80:])
if not roots:
    out.append('No kept runtime folder was reported by the live test.')
text = '\n'.join(out) + '\n'
counts = [{'session_ref': session, 'lineage_id': lineage,
           'module_send_attempts': len(requests), 'request_ids': requests,
           'rpc_invocations': sum(setup_rpc[(lineage, request)] for request in set(requests))}
          for (session, lineage), requests in sorted(setup_attempts.items())]
text += 'LIVE_MC_SETUP_SEND_ATTEMPTS ' + json.dumps(counts, sort_keys=True) + '\n'
text += 'LIVE_MC_LONGEST_LOCK_HOLDS_US ' + json.dumps(holds, sort_keys=True) + '\n'
if not counts:
    text += 'SETUP_EVIDENCE_UNAVAILABLE no durable Setup send records found\n'
mc_text = '\n'.join(mc_lines) + '\n'
for root in roots:
    text = text.replace(str(root), '<run>')
    mc_text = mc_text.replace(str(root), '<run>')
(evidence / 'runtime-log-evidence.txt').write_text(text)
(evidence / 'mc-complete.log').write_text(mc_text)
print(text, end='')
# Preserve all severities from the Magic Context logs, including lines omitted
# by the warning filter and final log tail.
print('LIVE_MC_COMPLETE_LOG_GZIP_BASE64 ' + base64.b64encode(gzip.compress(mc_text.encode())).decode())
PY

# Last, so they survive the job: the rows the test exported before teardown (Magic
# Context's pass trace, the harness's Setup rows and every notice header), then the
# report's steps and named checks.
python3 - "$evidence" <<'PY' || echo 'LIVE_MC_EXPORT_PRINT_FAILED'
import json, pathlib, re, sys
evidence = pathlib.Path(sys.argv[1])
exports = sorted(evidence.glob('*-runtime-rows.json'))
if not exports:
    print('LIVE_MC_EXPORT_UNAVAILABLE the live test wrote no runtime rows')
for path in exports:
    label = path.name[:-len('-runtime-rows.json')]
    rows = json.loads(path.read_text())
    def emit(kind, value):
        print(f'{kind} {label} ' + json.dumps(value, sort_keys=True))
    emit('LIVE_MC_ENGINE_SIDS', {key: rows.get(key) for key in (
        'session_ref', 'engine_sids_from_mc_log', 'engine_sid_derived_for_session',
        'mc_log_lines_naming_an_engine_sid')})
    for store in rows.get('mc_pass_trace', []):
        for session in store['sessions']:
            for table in ('mc_pass_trace', 'mc_pass_trace_history'):
                emit('LIVE_MC_' + table.upper(), {'store': store['store'],
                     'engine_sid': session['engine_sid'], 'rows': session[table]})
    for store in rows.get('harness_compaction_setup', []):
        emit('LIVE_MC_HARNESS_SETUP', store)
    for notice in rows.get('advance_notices', []):
        emit('LIVE_MC_ADVANCE_NOTICE', notice)
    for ready in rows.get('view_ready', []):
        emit('LIVE_MC_VIEW_READY', ready)
for path in sorted(evidence.glob('*-report.md')):
    print(f'LIVE_MC_KEY_RESULTS {path.name}')
    section = None
    for line in path.read_text().splitlines():
        if line.startswith('## '):
            section = line
        if line.startswith('### Point '):
            print(line)
        elif section == '## Steps' and line.startswith('- '):
            print('  step ' + line[2:][:600])
        elif re.match(r'- \w+=(true|false): ', line):
            print('  check ' + line[2:][:600])
PY
cat "$evidence/status.txt"
if [[ $status != 0 ]]; then
    exit "$status"
fi
exit "$teardown_status"
