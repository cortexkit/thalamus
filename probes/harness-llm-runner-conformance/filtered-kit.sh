#!/usr/bin/env bash
# Runs a named subset of the official kit's cases on Linux, under the resource watchdog.
# Usage: [KIT_HOST=claude-code|pi] KIT_CASES=case_a,case_b probes/harness-llm-runner-conformance/filtered-kit.sh
# At most 15 cases, the size of a narrow run. KIT_CASES_MAX raises that when the whole
# kit is split into shards across parallel jobs.
# KIT_HOST=claude-code runs the cases on Claude Code instead of OpenCode 2.
# The kit has no case-selection API, so this extracts the exact crate the lockfile pins,
# checks its checksum, and filters only the loop over CASES; case bodies are unchanged.
set -euo pipefail
umask 077
export TMPDIR="${TMPDIR:-/tmp}"
root="${KIT_PROOF_REPOSITORY:-$(cd "$(dirname "$0")/../.." && pwd)}"
cd "$root"
evidence="${LINUX_FILTERED_EVIDENCE:-$root/target/filtered-kit-evidence}"
mkdir -p "$evidence"
evidence="$(cd "$evidence" && pwd)"
export LINUX_FILTERED_EVIDENCE="$evidence"
if [[ ${KIT_RESOURCE_WATCHDOG_PID:-} != "$PPID" ]]; then
    exec python3 "$root/probes/linux_resource_watchdog.py" --log "$evidence/resource.log" \
        --case filtered-kit-setup -- bash "$0"
fi
work="$(mktemp -d "${TMPDIR:?}/bounded-kit.XXXXXX")"
probe="$root/probes/harness-llm-runner-conformance"
# The kit runs from its published source with only the selected cases left in its case
# loop (KIT_CASES, below). That copy is patched in by path, so cargo rewrites the
# probe's Cargo.lock.
# Build servers refuse writes to tracked files, so the kit builds from a mirror of the
# repository in scratch: every top-level entry is a link to the real one, except
# probes/, where this probe is a copy whose Cargo.lock cargo may rewrite. The relative
# paths in the probe's Cargo.toml and its tests resolve through the links.
mirror="$work/repo"
mkdir -p "$mirror/probes"
for entry in "$root"/* "$root"/.[!.]*; do
    name="$(basename "$entry")"
    case "$name" in probes|target|.git) continue ;; esac
    ln -s "$entry" "$mirror/$name"
done
for entry in "$root"/probes/*; do
    [ "$entry" = "$probe" ] || ln -s "$entry" "$mirror/probes/$(basename "$entry")"
done
mkdir -p "$mirror/probes/harness-llm-runner-conformance"
(cd "$probe" && tar --exclude=./target -cf - .) | (cd "$mirror/probes/harness-llm-runner-conformance" && tar -xf -)
cleanup() {
    python3 - "$work/scratch" "$evidence" <<'PY'
import json, os, pathlib, re, sys
root, evidence = map(pathlib.Path, sys.argv[1:])
selected = []
holds = {}
for path in root.rglob('*'):
    if path.is_symlink() or not path.is_file() or not ('.log' in path.name or 'stderr' in path.name or 'logs' in path.parts):
        continue
    try:
        with path.open(errors='replace') as stream:
            for line in stream:
                if ('native cut declined' in line or 'THALAMUS_CUT_WAIT' in line
                    or 'native cut marker write failed' in line
                    or any(term in line for term in ('panicked', 'overflowed its stack', 'fatal runtime', 'ERROR', 'module_id=thalamus-harness', 'pending Stop', 'session recovery will retry', 'adopted the OpenCode'))):
                    selected.append(f'{path.relative_to(root)}: {line.rstrip()}')
                if 'SESSION_LOCK_HOLD' in line:
                    fields = dict(re.findall(r'\b(held_from|held_line|hold_us)=([^\s]+)', line))
                    if set(fields) == {'held_from', 'held_line', 'hold_us'}:
                        site = fields['held_from'] + ':' + fields['held_line']
                        holds[site] = max(holds.get(site, 0), int(fields['hold_us']))
    except OSError as error:
        selected.append(f'cut trace unavailable for {path.relative_to(root)}: {error}')
text = '\n'.join(selected).replace(str(root), '<scratch>') + '\n'
(evidence / 'cut-trace.log').write_text(text)
observations = []
for path in sorted(root.rglob('*')):
    if path.name in ('restart-observation.log', 'native-message-schema.log', 'restart-failure.log') and path.is_file() and not path.is_symlink():
        observations.append(str(path.relative_to(root)) + '\n' + path.read_text())
(evidence / 'restart-observations.log').write_text('\n'.join(observations))
preflight = []
for path in sorted(root.rglob('*')):
    if 'smoke' in path.parts and path.is_file() and not path.is_symlink() and (path.suffix == '.log' or 'stderr' in path.name):
        with path.open('rb') as source:
            content = source.read(256 * 1024)
        preflight.append(str(path.relative_to(root)) + '\n' + content.decode(errors='replace'))
(evidence / 'preflight-logs.log').write_text('\n'.join(preflight))
# KIT_KEEP_LOGS=1 keeps every log file the case scratch held (the harness module's
# included), since the scratch is removed below, and each Claude Code session folder's
# launch prompt and session files (`.txt`, `.jsonl`), which record what Claude Code was
# started with and the requests it made.
if os.environ.get('KIT_KEEP_LOGS') == '1':
    import shutil
    kept = evidence / 'logs'
    for path in root.rglob('*'):
        claude_code = 'claude-code' in path.parts and path.suffix in ('.txt', '.jsonl')
        if path.is_file() and not path.is_symlink() and ('.log' in path.name or 'stderr' in path.name or 'logs' in path.parts or claude_code):
            target = kept / path.relative_to(root)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
print('FILTERED_KIT_CUT_TRACE ' + text, flush=True)
print('FILTERED_KIT_LONGEST_LOCK_HOLDS_US ' + json.dumps(holds, sort_keys=True), flush=True)
PY
    rm -rf "$work"
}
trap cleanup EXIT
export RUSTC_WRAPPER='' CARGO_BUILD_RUSTC_WRAPPER=''
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target/filtered-linux-kit}"
export THALAMUS_CONFORMANCE_SCRATCH="$work/scratch"
export THALAMUS_CONFORMANCE_PROGRESS=1
export CONFORMANCE_REPORT="$evidence/kit-report.txt"
python3 --version
rustc --version
cargo --version
pin="$(python3 - "$root/Cargo.toml" <<'PY'
import sys, tomllib
with open(sys.argv[1], 'rb') as source:
    print(tomllib.load(source)['workspace']['metadata']['subc-test-daemon']['rev'])
PY
)"
if [[ -n ${KIT_SUBCONSCIOUS_ARCHIVE:-} || -n ${KIT_SUBCONSCIOUS_COMMIT:-} ]]; then
    [[ -n ${KIT_SUBCONSCIOUS_ARCHIVE:-} && -n ${KIT_SUBCONSCIOUS_COMMIT:-} ]] || {
        echo "Name both KIT_SUBCONSCIOUS_ARCHIVE and KIT_SUBCONSCIOUS_COMMIT" >&2
        exit 2
    }
    # A remote job cannot see the caller's sibling checkout. Carry the exact archive and
    # commit proof produced by the two git commands below as untracked job inputs instead.
    cp "$root/$KIT_SUBCONSCIOUS_ARCHIVE" "$work/sub.tar.gz"
    cp "$root/$KIT_SUBCONSCIOUS_COMMIT" "$work/sub.commit"
else
    source_repository="${KIT_SUBCONSCIOUS_SOURCE:-$root/../subconscious}"
    git -C "$source_repository" archive "$pin" | gzip > "$work/sub.tar.gz"
    git -C "$source_repository" cat-file commit "$pin" > "$work/sub.commit"
fi
bash "$root/scripts/extract-pinned-tree.sh" "$work/sub.tar.gz" "$work/sub.commit" "$work/sub" "$pin"
export THALAMUS_SUBCONSCIOUS_ROOT="$work/sub"
# KIT_HOST=claude-code runs the kit's sessions on Claude Code instead of OpenCode 2.
case "${KIT_HOST:-opencode2}" in
opencode2)
    "$root/probes/opencode-linux/fetch.sh" "$work/opencode" "${KIT_OPENCODE_VERSION:-2.5.1}"
    export THALAMUS_OPENCODE2_BIN="$work/opencode/opencode"
    ;;
claude-code)
    "$root/probes/claude-code-linux/fetch.sh" "$work/claude-code"
    export THALAMUS_CLAUDE_CODE_BIN="$work/claude-code/claude"
    ;;
pi)
    npm ci --prefix "$root/pi-extension/thalamus" --cache "$TMPDIR/npm-cache"
    export PI_BIN="$root/pi-extension/thalamus/node_modules/.bin/pi"
    ;;
*)
    echo "KIT_HOST=$KIT_HOST: name opencode2, claude-code or pi" >&2
    exit 2
    ;;
esac
cargo build --locked --manifest-path "$work/sub/Cargo.toml" --bin ck-subc --bin ck-bus -j 8 \
    --target-dir "$CARGO_TARGET_DIR/daemon-$pin" --message-format=json-render-diagnostics \
    > "$evidence/daemon-build.jsonl"
CK_SUBC_BIN="$(python3 - "$evidence/daemon-build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    print(next(message['executable'] for message in map(json.loads, source)
               if message.get('reason') == 'compiler-artifact'
               and message.get('target', {}).get('name') == 'ck-subc' and message.get('executable')))
PY
)"
export CK_SUBC_BIN
CK_BUS_BIN="$(python3 - "$evidence/daemon-build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as source:
    print(next(message['executable'] for message in map(json.loads, source)
               if message.get('reason') == 'compiler-artifact'
               and message.get('target', {}).get('name') == 'ck-bus' and message.get('executable')))
PY
)"
export CK_BUS_BIN
# The around-message reader recorder uses the same private daemon, host and loopback
# model as the kit, but runs its own test and needs no published-kit case selection.
if [[ -n ${THALAMUS_AROUND_MESSAGE_CAPTURE:-} ]]; then
    # Cargo runs the test from the mirrored probe directory. Resolve a relative output
    # against the real checkout so return_paths can carry it back after the mirror is gone.
    if [[ $THALAMUS_AROUND_MESSAGE_CAPTURE != /* ]]; then
        export THALAMUS_AROUND_MESSAGE_CAPTURE="$root/$THALAMUS_AROUND_MESSAGE_CAPTURE"
    fi
    cargo test --offline --manifest-path "$mirror/probes/harness-llm-runner-conformance/Cargo.toml" \
        -j 8 --test live real_runner_around_message_capture -- --ignored --exact --nocapture --test-threads=1 \
        2>&1 | tee "$evidence/around-message.log"
    exit "${PIPESTATUS[0]}"
fi
kit="$(KIT_CASES="${KIT_CASES:?set KIT_CASES to a comma-separated list of case names}" python3 - "$probe/Cargo.lock" "$work" "$evidence" <<'PY'
import hashlib, io, json, os, pathlib, sys, tarfile, tomllib, urllib.request
lock, work, evidence = map(pathlib.Path, sys.argv[1:])
package = next(p for p in tomllib.loads(lock.read_text())['package']
               if p['name'] == 'cortexkit-role-llm-runner-conformance')
version = package['version']
url = f'https://static.crates.io/crates/cortexkit-role-llm-runner-conformance/cortexkit-role-llm-runner-conformance-{version}.crate'
archive = urllib.request.urlopen(url, timeout=60).read()
assert hashlib.sha256(archive).hexdigest() == package['checksum']
with tarfile.open(fileobj=io.BytesIO(archive)) as source:
    source.extractall(work / 'kit', filter='data')
kit = work / f'kit/cortexkit-role-llm-runner-conformance-{version}'
selected = [name for name in os.environ['KIT_CASES'].split(',') if name]
assert 1 <= len(selected) <= int(os.environ.get('KIT_CASES_MAX', '15')) and len(selected) == len(set(selected))
runner = kit / 'src/runner.rs'
original = runner.read_text()
needle = 'for (index, spec) in CASES.iter().enumerate() {'
assert original.count(needle) == 1, 'case-loop anchor changed; refuse to run'
filtered = 'const FILTERED_RESOURCE_CASES: &[&str] = &' + json.dumps(selected) + ';\n    '
filtered += 'for (index, spec) in CASES.iter().filter(|spec| FILTERED_RESOURCE_CASES.contains(&spec.name)).enumerate() {'
runner.write_text(original.replace(needle, filtered))
assert needle not in runner.read_text(), 'unfiltered loop remains; refuse to run'
(evidence / 'selection.json').write_text(json.dumps(selected, indent=2) + '\n')
(evidence / 'kit-source-proof.json').write_text(json.dumps({
    'version': package['version'], 'crate_sha256': package['checksum'],
    'selection': selected, 'change': 'only CASES iteration filtered; case bodies and assertions unchanged'
}, indent=2) + '\n')
print(kit)
PY
)"
printf 'BOUNDED_KIT_SELECTION '; python3 -c 'import pathlib,sys; print(pathlib.Path(sys.argv[1]).read_text())' "$evidence/selection.json"
# A failed build or preflight must not reuse a report from a previous invocation.
rm -f "$CONFORMANCE_REPORT"
set +e
kit_test=(cargo test --offline --manifest-path "$mirror/probes/harness-llm-runner-conformance/Cargo.toml" \
    --config "patch.crates-io.cortexkit-role-llm-runner-conformance.path=\"$kit\"" \
    -j 8 --test live real_runner_conformance -- --ignored --exact --nocapture --test-threads=1)
"${kit_test[@]}" 2>&1 | tee "$evidence/kit.log"
status=${PIPESTATUS[0]}
# The kit's whole-suite verdict passes only when at least one crash case killed a real
# process, so a selection in which no crash case could run always fails it: one with no
# crash case, or one whose crash cases were all skipped or not applicable for what the
# adapter declares. In that case alone the run is judged by the selected cases' own
# outcomes; any FAIL still fails the run. A crash case that ran without the kit counting a
# kill is not excused. The launcher that splits the whole kit over several runs applies
# the kit's rule to them together (kit_shards.py).
set +e
python3 - "$evidence" "$status" <<'PY'
import json, pathlib, sys, time
root = pathlib.Path(sys.argv[1])
selected = set(json.loads((root / 'selection.json').read_text()))
report = (root / 'kit-report.txt').read_text()
# Kit 0.14.0 puts a ':' after the case name on FAIL and N/A lines; older kits don't.
actual = {parts[1].rstrip(':') for line in report.splitlines() if (parts := line.split()) and parts[0] in ('PASS', 'FAIL', 'SKIP', 'N/A')}
assert actual == selected, (actual, selected)
for _ in range(40):
    peaks = [json.loads(line.split(' ', 1)[1]) for line in (root / 'resource.log').read_text().splitlines()
             if line.startswith('KIT_CASE_SERVER_PEAK ')]
    by_case = {p['case']: p['peak_servers'] for p in peaks if p['case'] in selected}
    if set(by_case) == selected:
        break
    time.sleep(.05)
assert set(by_case) == selected, ('missing peaks', selected - set(by_case))
for case, peak in sorted(by_case.items()):
    print('FILTERED_KIT_CASE_PEAK ' + json.dumps({'case': case, 'sampled_peak_servers': peak}))
print('FILTERED_KIT_CASES_EXECUTED ' + str(len(actual)))
failed = sorted(parts[1].rstrip(':') for line in report.splitlines() if (parts := line.split()) and parts[0] == 'FAIL')
verdict = next((line for line in report.splitlines() if line.startswith('VERDICT')), 'VERDICT missing from the kit report')
print('FILTERED_KIT_FAILED ' + json.dumps(failed))
print(verdict)
outcomes = {parts[1].rstrip(':'): parts[0] for line in report.splitlines()
            if (parts := line.split()) and parts[0] in ('PASS', 'FAIL', 'SKIP', 'N/A')}
ran_crash = sorted(name for name, outcome in outcomes.items()
                   if name.startswith('crash_at_') and outcome in ('PASS', 'FAIL'))
no_kill_only = 'no kill was made in this run' in verdict and not ran_crash
passed = not failed and (sys.argv[2] == '0' or no_kill_only)
print('FILTERED_KIT_RESULT ' + ('passed' if passed else 'failed'))
for line in report.splitlines():
    parts = line.split(None, 2)
    if len(parts) >= 2 and parts[0] in ('PASS', 'FAIL', 'SKIP', 'N/A'):
        detail = parts[2] if len(parts) > 2 else ''
        print('FILTERED_KIT_CASE_RESULT ' + json.dumps({
            'case': parts[1].rstrip(':'), 'outcome': parts[0], 'detail': detail[:2000],
        }))
sys.exit(0 if passed else 1)
PY
result=$?
set -e
printf 'FILTERED_KIT_SUITE_EXIT %s\n' "$status"
exit "$result"
