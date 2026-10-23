"""Refusal tests for the Python, Node and shell scripts that stop processes.

A test or probe script may signal only a process it created. These tests rebuild each
way scripts here used to pick a target that broke that rule: a process found in the
process table, a target matched by its command line or arguments, a whole process group,
a stored PID signalled after its process was reaped, and the values 0, 1 and negative
numbers, which mean "my own group" or "every process I may signal". Each test asserts that
no signal was dispatched. The sinks are recording fakes, so nothing here can reach a real
process, and a test fails if its site goes back to the old selection.

CI runs them from the same job as the other probe checks:

    python3 -m unittest probes/test_process_signal_refusals.py
"""
from __future__ import annotations

import ast
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
SLEEP = "sleep 41.731"


def load(relative, name):
    """Import a repository module by path, without running its command-line entry point."""
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def definitions(relative, names, namespace):
    """Execute only the named top-level definitions of a script, never its body."""
    tree = ast.parse((ROOT / relative).read_text())
    selected = [node for node in tree.body
                if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and node.name in names]
    if {getattr(node, "name") for node in selected} != set(names):
        raise AssertionError(f"missing definitions in {relative}: {names}")
    exec(compile(ast.Module(body=selected, type_ignores=[]), relative, "exec"), namespace)
    return namespace


def body_of(relative, name):
    """The unparsed body of one function, for running a loop out of its module."""
    tree = ast.parse((ROOT / relative).read_text())
    node = next(item for item in tree.body if isinstance(item, ast.FunctionDef) and item.name == name)
    return tree, node


class Recorder:
    """A signal sink that records instead of delivering."""

    def __init__(self):
        self.calls = []

    def kill(self, *args, **kwargs):
        self.calls.append(("kill", args))
        return None

    def killpg(self, *args, **kwargs):
        self.calls.append(("killpg", args))
        return None

    def process_kill(self, *args, **kwargs):
        self.calls.append(("process.kill", args))
        return None

    def subprocess_run(self, *args, **kwargs):
        self.calls.append(("subprocess.run", args))
        return types.SimpleNamespace(stdout="", returncode=0, stderr="")

    def dispatched(self):
        return [call for call in self.calls if call[0] != "subprocess.run"]


class _RecordingOS:
    """Stands in for the `os` module where it is imported: signals record, the rest is real."""

    def __init__(self, recorder):
        self._recorder = recorder

    def kill(self, *args, **kwargs):
        self._recorder.kill(*args, **kwargs)

    def killpg(self, *args, **kwargs):
        self._recorder.killpg(*args, **kwargs)

    def __getattr__(self, name):
        return getattr(os, name)


class GuardLedger(unittest.TestCase):
    """The Python private-host ledger, in `probes/opencode/process_guard.py`."""

    def setUp(self):
        self.guard = load("probes/opencode/process_guard.py", "refusal_process_guard")
        self.recorder = Recorder()
        self.private = Path(tempfile.mkdtemp(prefix="refusal-guard-")) / "private"
        (self.private / "run").mkdir(parents=True)
        # Every decision input is a Mock so a test states its own facts; the real signal sink
        # is kept aside for the one test that watches it, and `os.kill` always records.
        self.guard._original_signal_process = self.guard._signal_process
        for name, value in (("process_identity", Mock(return_value=None)),
                            ("_executable_inside", Mock(return_value=False)),
                            ("_executable_path", Mock(return_value=None)),
                            ("_signal_process", Mock()),
                            ("_wait_process_gone", Mock(return_value=True)),
                            # A proxy for the real module whose two signal entry points record;
                            # everything else (chmod, getpgid, fspath) stays the real thing.
                            ("os", _RecordingOS(self.recorder))):
            patcher = patch.object(self.guard, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def record(self, **overrides):
        record = {"pid": 4100, "pgid": 4100, "start_time": "old", "runtime_dir": str(self.private / "run"),
                  "origin": "external", "executable": str(self.private / "run/bin/opencode")}
        record.update(overrides)
        return record

    def current(self, **overrides):
        current = {"pid": 4100, "pgid": 4100, "start_time": "old",
                   "argv": ["/usr/bin/unrelated", "--log=" + str(self.private / "run/output")]}
        current.update(overrides)
        return current

    def test_argument_marker_does_not_authorize_an_unrelated_executable(self):
        """An adopted process must run code from the private root, not merely name it."""
        self.guard.process_identity.return_value = self.current()
        self.assertFalse(self.guard._record_matches(self.record(), self.private))
        manager = self.guard.ProcessGroupManager("refusal", private_dir=self.private)
        try:
            with self.assertRaisesRegex(RuntimeError, "private runtime"):
                manager.track_external(4100, self.private / "run")
        finally:
            manager.close()
        self.assertEqual(self.recorder.dispatched(), [])

    def test_group_leadership_is_required(self):
        """A matching non-leader or a group of 0/1 is refused, never signalled."""
        self.guard.process_identity.return_value = self.current()
        for pgid in (0, 1, 9999):
            with self.subTest(pgid=pgid):
                self.assertFalse(self.guard._record_matches(self.record(pgid=pgid), self.private))

    def test_reused_pid_is_never_signalled(self):
        """A pid whose start time changed is not the recorded process, so no signal.

        The fixture presents the same pid twice with two different start times: once when the
        record was made, and once just before the signal. The sink is the guard's real one and
        the fixture `os` records what it dispatches, so removing the start-time recheck turns
        this test red instead of letting it count refusals.
        """
        reads = []

        def identity(pid):
            if not reads:
                reads.append("recorded")
                return self.current(start_time="recorded")
            reads.append("reused")
            return self.current(start_time="reused")

        with patch.object(self.guard, "process_identity", identity):
            # The first read is the record's own; every later read is a fresh look at the pid.
            record = self.record(start_time=self.guard.process_identity(4100)["start_time"])
            with patch.object(self.guard, "_signal_process", self.guard._original_signal_process), \
                 patch.object(self.guard, "_wait_process_gone", return_value=False):
                # The fixed code refuses before any send and returns; a regression sends and
                # then cannot reap the fixture pid, which surfaces as a RuntimeError.
                try:
                    self.guard._terminate_record(record)
                except RuntimeError:
                    pass
        self.assertGreaterEqual(len(reads), 2, "the fixture did not present a reused pid")
        self.assertEqual(self.recorder.dispatched(), [],
                         "a signal was dispatched to a pid whose recorded start time no longer matches")

    def test_post_leader_cleanup_never_signals_an_argument_only_member(self):
        """A group member found by an argument does not authorize the group."""
        self.guard.process_identity.return_value = self.current()
        self.assertFalse(self.guard._group_has_runtime_member(4100, self.private / "run"))
        self.assertEqual(self.recorder.dispatched(), [])

    def test_special_process_ids_are_refused_at_the_sink(self):
        """Pid 0 and 1 are refused before any signal call is made."""
        fake_os = types.SimpleNamespace(kill=self.recorder.kill, killpg=self.recorder.killpg)
        for pid in (0, 1):
            with self.subTest(pid=pid), patch.object(self.guard, "os", fake_os), \
                 patch.object(self.guard, "_signal_process", self.guard._original_signal_process), \
                 self.assertRaises(ValueError):
                self.guard._signal_process(pid, signal.SIGKILL, self.record(pid=pid))
        self.assertEqual(self.recorder.dispatched(), [])


class PythonProbeSites(unittest.TestCase):
    """Python scripts that select processes from a table or escalate by number."""

    def test_codex_probe_does_not_escalate_after_reaping_its_leader(self):
        """An unconditional KILL after a completed wait is gone."""
        recorder = Recorder()
        namespace = definitions(
            "probes/codex/probe.py", ["Processes"],
            dict(os=types.SimpleNamespace(killpg=recorder.killpg, kill=recorder.kill),
                 signal=signal,
                 subprocess=types.SimpleNamespace(TimeoutExpired=subprocess.TimeoutExpired)))
        processes = namespace["Processes"]()
        child = Mock(pid=4100)
        processes.stop(child)
        self.assertEqual(recorder.dispatched(), [])
        self.assertEqual(child.kill.call_count, 0, "the probe sent a second signal to a reaped child")

    def test_scaling_driver_reaps_only_recorded_identities(self):
        """No table sweep, no group, and no scratch folder means no targets at all."""
        recorder = Recorder()
        namespace = definitions("probes/opencode-scaling/drive.py",
                                ["process_identity", "readable_identities", "survivors", "reap"],
                                dict(json=json, os=types.SimpleNamespace(kill=recorder.kill, killpg=recorder.killpg),
                                     signal=signal, time=types.SimpleNamespace(monotonic=lambda: 0),
                                     subprocess=types.SimpleNamespace(run=Mock(return_value=types.SimpleNamespace(
                                         stdout="6 1 harness-real-opencode1-scaling-other owner-watch.sh\n",
                                         returncode=0))),
                                     Path=Path))
        namespace["process_identity"] = lambda pid: {"start_time": "old", "pgid": pid}
        self.assertEqual(namespace["reap"](None, wait_s=0), [])
        self.assertEqual(recorder.dispatched(), [])

    def test_pi_probe_reports_its_exact_sleep_survivors(self):
        """A process found by command text is reported, never killed."""
        recorder = Recorder()
        # The module's own `os` and `signal` are used, with only `kill` replaced, so a signal
        # this function sends is recorded rather than merely referenced.
        fake_os = types.SimpleNamespace(kill=recorder.kill, killpg=recorder.killpg)
        namespace = dict(subprocess=types.SimpleNamespace(run=Mock(return_value=types.SimpleNamespace(
            stdout="6100 6100 4230 sleep 41.731\n"))),
            os=fake_os, signal=signal, say=Mock(), LONG_TOOL_SLEEP=SLEEP)
        definitions("probes/pi/probe.py", ["long_tool_processes"], namespace)
        definitions("probes/pi/probe.py", ["report_survivors"], namespace)
        rows = namespace["long_tool_processes"]()
        self.assertEqual(rows, [[6100, 6100, 4230]], "the measured row was not found by the test")
        namespace["report_survivors"]("test", rows)
        self.assertEqual(recorder.dispatched(), [])

    def test_legacy_replay_reports_stragglers(self):
        """A pgrep match is reported, not killed."""
        recorder = Recorder()
        namespace = definitions("probes/cc_legacy_replay/legacy_replay.py", ["find_stragglers"],
                                dict(subprocess=types.SimpleNamespace(run=Mock(return_value=types.SimpleNamespace(
                                    stdout="6100 0")), CompletedProcess=subprocess.CompletedProcess),
                                    os=types.SimpleNamespace(getpid=lambda: 9999, kill=recorder.kill,
                                                             killpg=recorder.killpg),
                                    log=Mock(), Path=Path))
        found = namespace["find_stragglers"](Path("/private/run"))
        self.assertEqual([row["pid"] for row in found], [6100])
        self.assertEqual(recorder.dispatched(), [])


class NodeSites(unittest.TestCase):
    """The Node private-host ledger in `probes/opencode/question_surface_probe.mjs`."""

    def run_node(self, script):
        result = subprocess.run(["node", "-e", script], text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def probe_source(self, start, end):
        source = (ROOT / "probes/opencode/question_surface_probe.mjs").read_text()
        return source[source.index(start):source.index(end)]

    def test_record_requires_group_leadership_and_refuses_signal_zero(self):
        """A matching non-leader is refused, and 0/1 are never read as a group."""
        functions = self.probe_source("function identity(pid) {", "async function reapPreviousRun")
        prelude = """
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const runtime = '/private';
const ledgerPath = '/private/ledger.json';
  // pid 200 leads its own group; pid 202 is alive with a matching start time and a command
  // inside the private runtime, but it sits in group 200. Only the leadership check refuses
  // pid 202, so removing that check lets its TERM and KILL reach the recorder below.
const rows = {200: 'Wed Oct 23 10:15:04 2026 200 /private/run/bin/opencode --serve',
              202: 'Wed Oct 23 10:15:04 2026 200 /private/run/bin/opencode --serve'};
const sent = [];
process.kill = (...args) => sent.push(args);
const spawnSync = (program, args) => {
  if (program !== 'ps') throw new Error('unexpected program ' + program);
  const output = rows[args[1]] ?? '';
  return {status: output ? 0 : 1, stdout: output};
};
"""
        checks = """
(async () => {
  assert.equal(identity(200).pgid, 200);
  // Group 0 and 1 are refused before any read: `identity` returns nothing for them.
  assert.equal(identity(0), null, 'signal 0 target must be refused');
  assert.equal(identity(1), null, 'signal 1 target must be refused');
  const record = {pid: 202, pgid: 200, start_time: 'Wed Oct 23 10:15:04 2026', runtime_dir: '/private/run'};
  assert.equal(recordMatches(record), false, 'a non-leader record must be refused');
  let refused = false;
  try { await terminateProcess(record); } catch (error) { refused = /unverified/.test(String(error)); }
  assert.ok(refused, 'the non-leader target was not refused');
  assert.deepEqual(sent, [], 'a signal reached a non-leader target');
  // The positive control: the leader itself matches, so the refusals above are not vacuous.
  assert.equal(recordMatches({pid: 200, pgid: 200, start_time: 'Wed Oct 23 10:15:04 2026',
    runtime_dir: '/private/run'}), true);
  console.log('refused');
})();
"""
        self.assertEqual(self.run_node(prelude + functions + checks), "refused")

    def test_terminate_process_refuses_special_ids(self):
        """Pid 0 and 1 are refused before a signal call is made."""
        # The helpers the ledger uses, copied in source order up to the start command.
        functions = self.probe_source("function identity(pid) {", "async function reapPreviousRun")
        prelude = """
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const runtime = '/private';
const ledgerPath = '/private/ledger.json';
const sent = [];
const process = {kill: (...args) => sent.push(args)};
const spawnSync = () => ({status: 1, stdout: ''});
"""
        checks = """
(async () => {
  for (const pid of [0, 1]) {
    let refused = false;
    try { await terminateProcess({pid, pgid: pid, start_time: 'x', runtime_dir: '/private'}); }
    catch (error) { refused = /special process id/.test(String(error)) || /unverified/.test(String(error)); }
    assert.ok(refused, 'pid ' + pid + ' must be refused');
  }
  assert.deepEqual(sent, []);
  console.log('refused');
})();
"""
        self.assertEqual(self.run_node(prelude + functions + checks), "refused")


class ShellSites(unittest.TestCase):
    """Shell and Node signal sites."""

    def run_owner_watch(self):
        """Run the launcher's cleanup against a recording `kill`, with no real processes."""
        source = (ROOT / "probes/opencode-scaling/owner-watch.sh").read_text()
        prelude = (
            "owner=$1; child=$2\n"
            "kill() { printf 'RECORDED %s\\n' \"$*\"; if [ \"$1\" = -0 ]; then return 1; fi; }\n"
            "readonly -f kill\n"
            "sleep() { :; }\n")
        # `--` ends the option list, so the launcher's "$3" is the name of the stand-in
        # command it would run; nothing is executed before the first recorded signal anyway.
        return subprocess.run(["sh", "-c", prelude + source, "owner-watch", "3000", "4100", "--", "true"],
                              text=True, capture_output=True)

    def test_owner_watch_never_signals_its_callers_group(self):
        """The escalation to `kill -KILL 0` is gone; only the child pid is signalled."""
        result = self.run_owner_watch()
        self.assertNotIn("-KILL 0", result.stdout)
        self.assertNotIn("-KILL -", result.stdout)
        self.assertNotIn("-TERM 0", result.stdout)
        self.assertNotIn("-TERM -", result.stdout)


class RemainingSinks(unittest.TestCase):
    """No tracked probe, E2E or script file still builds a group or special target."""

    # Each pattern names an argument or call that addresses a group (or 0/1) rather than one
    # process. Signal 0 is a pure observation and delivers nothing, so it is not listed.
    PATTERNS = (
        "kill -KILL 0", "kill -TERM 0", "kill -9 0", "kill -KILL -", "kill -TERM -",
        "kill -- -", '"-9", pid', "killpg(",
    )
    # Directories that hold scripts. Rust files are not read here; the Rust signal sites have
    # their own refusal tests in the crates.
    ROOTS = ("probes", "e2e", "opencode-plugin", "pi-extension", "claude-plugin", "scripts")

    def test_no_script_builds_a_group_or_special_signal_target(self):
        offenders = []
        for root in self.ROOTS:
            for path in (ROOT / root).rglob("*"):
                if path.suffix not in (".py", ".mjs", ".js", ".sh") or not path.is_file():
                    continue
                if "node_modules" in path.parts or path.name.startswith("test_"):
                    continue
                for number, line in enumerate(path.read_text(errors="replace").splitlines(), 1):
                    stripped = line.split("#", 1)[0]
                    for pattern in self.PATTERNS:
                        if pattern not in stripped:
                            continue
                        if pattern == "killpg(" and ", 0)" in stripped:
                            continue  # observation only: signal 0 delivers nothing
                        offenders.append(f"{path.relative_to(ROOT)}:{number}: {stripped.strip()}")
        self.assertEqual(offenders, [], "these lines still address a group or a special target")


if __name__ == "__main__":
    unittest.main(verbosity=2)
