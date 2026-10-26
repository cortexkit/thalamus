#!/usr/bin/env bash
# Runs a named subset of the official kit's cases on Linux, under the resource watchdog.
# Usage: KIT_CASES=case_a,case_b probes/harness-llm-runner-conformance/filtered-kit.sh
# The kit has no case-selection API, so this extracts the exact crate the lockfile pins,
# checks its checksum, and filters only the loop over CASES; case bodies are unchanged.
set -euo pipefail
umask 077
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
cp "$probe/Cargo.lock" "$work/original.lock"
cleanup() {
    cp "$work/original.lock" "$probe/Cargo.lock"
    python3 - "$work/scratch" "$evidence" <<'PY'
import json, pathlib, re, sys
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
                    or any(term in line for term in ('panicked', 'overflowed its stack', 'fatal runtime', 'ERROR', 'module_id=thalamus-harness'))):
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
if [[ ${KIT_MUTATION_PROOF:-} == 1 ]]; then
    python3 - "$probe/tests/support" "$evidence" <<'PY'
import pathlib, sys
applied = []
for name in ('kit_bus.rs', 'native.rs', 'rig.rs'):
    path = pathlib.Path(sys.argv[1]) / name
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if 'NON-VACUITY BREAK' in line:
            applied.append(f'MUTATION_APPLIED {path}:{number}: {line.strip()}')
for line in applied:
    print(line)
(pathlib.Path(sys.argv[2]) / 'mutation-applied.txt').write_text('\n'.join(applied) + '\n')
PY
fi
pin="$(python3 - "$root/Cargo.toml" <<'PY'
import sys, tomllib
with open(sys.argv[1], 'rb') as source:
    print(tomllib.load(source)['workspace']['metadata']['subc-test-daemon']['rev'])
PY
)"
source_repository="${KIT_SUBCONSCIOUS_SOURCE:-/Users/sampleuser/Work/Projects/CortexKit/subconscious}"
mkdir -p "$work/sub"
git -C "$source_repository" archive "$pin" | tar -x -C "$work/sub"
git -C "$work/sub" init --quiet
git -C "$source_repository" rev-parse --path-format=absolute --git-path objects > "$work/sub/.git/objects/info/alternates"
git -C "$work/sub" update-ref --no-deref HEAD "$pin"
export THALAMUS_SUBCONSCIOUS_ROOT="$work/sub"
"$root/probes/opencode-linux/fetch.sh" "$work/opencode"
export THALAMUS_OPENCODE_BIN="$work/opencode/opencode"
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
assert 1 <= len(selected) <= 15 and len(selected) == len(set(selected))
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
kit_test=(cargo test --offline --manifest-path "$probe/Cargo.toml" \
    --config "patch.crates-io.cortexkit-role-llm-runner-conformance.path=\"$kit\"" \
    -j 8 --test live real_runner_conformance -- --ignored --exact --nocapture --test-threads=1)
if [[ ${KIT_MUTATION_PROOF:-} == 1 ]]; then
    # Keep case boundaries visible to the watchdog, while the outer Cargo
    # no-real-kill failure stays out of the mutation runner's test-name parser.
    "${kit_test[@]}" 2>&1 | python3 -u -c '
import pathlib, sys
with pathlib.Path(sys.argv[1]).open("w") as log:
    for line in sys.stdin:
        log.write(line)
        log.flush()
        for marker in ("KIT_CASE_START ", "KIT_CASE_END "):
            if marker in line:
                print(line[line.index(marker):], end="", flush=True)
                break
' "$evidence/kit.log"
    status=${PIPESTATUS[0]}
else
    "${kit_test[@]}" 2>&1 | tee "$evidence/kit.log"
    status=${PIPESTATUS[0]}
fi
# The kit's whole-suite verdict passes only when at least one crash case killed a real
# process, so a selection without a crash case always fails it. In that case alone the
# run is judged by the selected cases' own outcomes; any FAIL still fails the run.
set +e
python3 - "$evidence" "$status" <<'PY'
import json, os, pathlib, sys, time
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
if os.environ.get('KIT_MUTATION_PROOF') == '1':
    # Expose the real case result to the command mutation runner, not the outer
    # Cargo test's no-real-kill verdict. SKIP/N/A cases provide no mutation proof.
    outcomes = {parts[1].rstrip(':'): parts[0] for line in report.splitlines()
                if (parts := line.split()) and parts[0] in ('PASS', 'FAIL', 'SKIP', 'N/A')}
    assert all(outcome in ('PASS', 'FAIL') for outcome in outcomes.values()), outcomes
    print(f'FILTERED_KIT_MUTATION_CASES {len(outcomes)} executed')
    for case, outcome in sorted(outcomes.items()):
        print(f'test {case} ... ' + ('ok' if outcome == 'PASS' else 'FAILED'))
verdict = next((line for line in report.splitlines() if line.startswith('VERDICT')), 'VERDICT missing from the kit report')
print('FILTERED_KIT_FAILED ' + json.dumps(failed))
print(verdict)
no_kill_only = ('no kill was made in this run' in verdict
                and not any(name.startswith('crash_at_') for name in selected))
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
