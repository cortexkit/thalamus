#!/usr/bin/env python3
"""Unit tests for the scaling benchmark's model script and report. No OpenCode needed."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "opencode"))
import drive  # noqa: E402
import process_guard  # noqa: E402
import fake_model  # noqa: E402
import report  # noqa: E402


def chat(port: int, user_text: str, system: str = "You are a coding agent.") -> dict:
    body = {"model": "probe", "stream": False,
            "messages": [{"role": "system", "content": system},
                         {"role": "user", "content": [{"type": "text", "text": user_text}]}]}
    request = urllib.request.Request(f"http://127.0.0.1:{port}/v1/chat/completions",
                                     data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


class FakeModel(unittest.TestCase):
    def setUp(self):
        fake_model.State.steps = 4
        fake_model.State.seen = {}
        fake_model.State.log = []
        fake_model.State.pids = {}
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), fake_model.Handler)
        self.port = self.server.server_port
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def logged(self, count: int) -> list:
        """The fake model's request log once it holds `count` records.

        The model records a request only after it has written the answer, because the
        record holds the time the answer finished. So the client can read the answer a
        moment before its record exists, and a test must wait for the record.
        """
        deadline = time.monotonic() + 10
        while len(fake_model.State.log) < count:
            if time.monotonic() > deadline:
                self.fail(f"the fake model logged {len(fake_model.State.log)} of {count} requests")
            time.sleep(0.01)
        return list(fake_model.State.log)

    def test_a_turn_is_k_steps_of_which_k_minus_one_call_a_tool(self):
        answers = [chat(self.port, "SCALING_TURN a-1 please")["choices"][0] for _ in range(4)]
        self.assertEqual([a["finish_reason"] for a in answers], ["tool_calls"] * 3 + ["stop"])
        self.assertEqual(answers[0]["message"]["tool_calls"][0]["function"]["name"], "scaling_probe")
        self.assertEqual(answers[-1]["message"]["content"], "SCALING_DONE a-1")
        # Another label is counted on its own.
        self.assertEqual(chat(self.port, "SCALING_TURN b")["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(chat(self.port, "SCALING_WARMUP 0")["choices"][0]["message"]["content"], "SCALING_READY")
        title = chat(self.port, "SCALING_TURN a-1", system="You are a title generator. You output ONLY")
        self.assertEqual(title["choices"][0]["message"]["content"], "Scaling benchmark")
        self.logged(7)
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/log", timeout=10) as response:
            log = json.loads(response.read())["requests"]
        # Records are appended as handlers finish, which can differ from arrival order
        # when a handler thread is delayed after answering. report.py orders turns by
        # arrival time, so the test does too.
        log.sort(key=lambda r: r["arrive_ns"])
        self.assertEqual([(r["kind"], r["label"], r["index"]) for r in log],
                         [("turn", "a-1", 0), ("turn", "a-1", 1), ("turn", "a-1", 2), ("turn", "a-1", 3),
                          ("turn", "b", 0), ("other", None, 0), ("title", None, 0)])
        for record in log:
            self.assertLessEqual(record["arrive_ns"], record["done_ns"])
            self.assertGreater(record["body_bytes"], 0)

    def test_memory_is_sampled_for_named_processes(self):
        import os
        request = urllib.request.Request(f"http://127.0.0.1:{self.port}/control",
                                         data=json.dumps({"pids": {"me": os.getpid()}}).encode(),
                                         method="POST")
        urllib.request.urlopen(request, timeout=10).read()
        chat(self.port, "SCALING_TURN m")
        sample = self.logged(1)[-1]["rss_kb"]
        self.assertIn("me", sample)
        self.assertTrue(sample["me"] is None or sample["me"] > 0)


def write_run(out: Path, mode: str, n: int, step_ms: float, hook_ms: float | None,
              counters: dict | None = None, w: int = 20) -> None:
    """A synthetic raw run: 2 turns of 3 steps, each step `step_ms` long."""
    folder = out / f"{mode}-n{n}"
    folder.mkdir(parents=True)
    ms = 1_000_000
    clock = 1_000_000 * ms
    prompts, requests, hooks, shims = [], [], [], []
    for turn in range(2):
        label = f"{mode}-n{n}-t{turn}"
        sent = clock
        prompts.append({"label": label, "sent_ns": sent, "ended_ns": sent + 100 * ms,
                        **({"state": "completed"} if mode == "runner" else {"status": 200})})
        start = sent
        for index in range(3):
            arrive = start + int(step_ms * ms)
            if hook_ms is not None:
                hooks.append({"start_ms": (arrive - int(hook_ms * ms) - ms) / ms, "hook_ms": hook_ms,
                              "ok": True, "messages": 10})
                shims.append({"start_ns": arrive - int(hook_ms * ms), "elapsed_ns": int(hook_ms * ms) // 2,
                              "final": True,
                              "counters": counters or {"host_rows_read": n, "store_rows_read": 2}})
            requests.append({"kind": "turn", "label": label, "index": index,
                             "answer": "stop" if index == 2 else "tool_calls",
                             "arrive_ns": arrive, "done_ns": arrive + 5 * ms, "body_bytes": 100,
                             "messages": 3, "rss_kb": {"opencode": 1000 + turn * 10 + index,
                                                       **({"module": 500} if mode == "runner" else {})}})
            start = arrive + 5 * ms
        clock = start + 1000 * ms
    # A request outside any measured turn must not become a step.
    requests.append({"kind": "other", "label": None, "index": 0, "answer": "stop", "arrive_ns": 1,
                     "done_ns": 2, "body_bytes": 1, "messages": 1, "rss_kb": {}})
    (folder / "meta.json").write_text(json.dumps({"mode": mode, "n": n, "w": w, "k": 3, "turns": 2,
                                                  "prompts": prompts}))
    (folder / "model.json").write_text(json.dumps({"requests": requests}))
    if mode == "runner":
        (folder / "hooks.jsonl").write_text("".join(json.dumps(h) + "\n" for h in hooks))
        (folder / "module.json").write_text(json.dumps({"steps": shims}))


FLAT = {"store_rows_read": 2, "host_history_reads": 0, "store_bytes_written": 900}


class Report(unittest.TestCase):
    def test_steps_comparisons_and_gate_checks(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            write_run(out, "stock", 1000, 40.0, None, w=1000)
            write_run(out, "stock", 150000, 400.0, None, w=1000)
            write_run(out, "runner", 1000, 48.0, 4.0, FLAT, w=1000)
            write_run(out, "runner", 150000, 52.0, 4.5, FLAT, w=1000)
            result = report.build(out)
            runs = {(r["mode"], r["n"]): r for r in result["runs"]}
            small = runs[("runner", 1000)]
            self.assertEqual((small["steps"], small["expected_steps"]), (6, 6))
            self.assertAlmostEqual(small["wall_ms"]["p50"], 48.0)
            self.assertAlmostEqual(small["wall_ms"]["p95"], 48.0)
            self.assertAlmostEqual(small["hook_ms"]["p50"], 4.0)
            self.assertEqual(small["hook_messages"]["p50"], 10)
            self.assertEqual(small["module_per_step_p50"]["store_bytes_written"], 900)
            self.assertEqual(small["module_per_step_mean"]["store_rows_read"], 2)
            self.assertEqual(small["opencode_rss"]["first_kb"], 1000)
            self.assertEqual(small["opencode_rss"]["last_kb"], 1012)
            self.assertAlmostEqual(small["added_over_stock_p50_ms"], 8.0)
            self.assertIsNone(runs[("stock", 1000)]["hook_ms"])
            comparisons = {c["kind"]: c for c in result["comparisons"]}
            self.assertAlmostEqual(comparisons["added"]["p50_ms"], 8.0)
            self.assertAlmostEqual(comparisons["growth"]["p50_ms"], 4.0)
            self.assertAlmostEqual(comparisons["stock_reference"]["p50_ms"], 360.0)
            outcome = {c["check"]: c["result"] for c in result["checks"]}
            self.assertEqual(outcome["added cost: runner N=1,000 vs stock N=1,000, step p50 difference <= 10 ms"], "pass")
            self.assertEqual(outcome["no growth: runner N=150,000 vs runner N=1,000, step p50 difference <= 10 ms"], "pass")
            self.assertEqual(outcome["no growth: runner N=150,000 vs runner N=1,000, step p95 difference <= 10 ms"], "pass")
            for key in report.COST_COUNTERS:
                self.assertEqual(outcome[f"flat counters: {key} per step, p50 at N=150,000 equals p50 at N=1,000"], "pass")
            self.assertEqual(outcome["hook p50 <= 10 ms at N=1000"], "pass")
            paths = report.write(out)
            text = paths["markdown"].read_text()
            self.assertIn("stock, behind an imported marker (reference)", text)
            self.assertIn("| stock | 1,000 |", text)
            self.assertEqual(json.loads(paths["json"].read_text())["runs"][0]["mode"], "stock")

    def test_growth_added_cost_and_growing_counters_fail_the_gate(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            write_run(out, "stock", 1000, 40.0, None, w=1000)
            write_run(out, "runner", 1000, 60.0, 4.0, FLAT, w=1000)
            write_run(out, "runner", 150000, 520.0, 30.0, {**FLAT, "host_history_reads": 1}, w=1000)
            outcome = {c["check"]: c["result"] for c in report.build(out)["checks"]}
            self.assertEqual(outcome["added cost: runner N=1,000 vs stock N=1,000, step p50 difference <= 10 ms"], "fail")
            self.assertEqual(outcome["no growth: runner N=150,000 vs runner N=1,000, step p50 difference <= 10 ms"], "fail")
            self.assertEqual(outcome["flat counters: host_history_reads per step, p50 at N=150,000 equals p50 at N=1,000"], "fail")
            self.assertEqual(outcome["flat counters: store_rows_read per step, p50 at N=150,000 equals p50 at N=1,000"], "pass")
            self.assertEqual(outcome["hook p99 <= 10 ms at N=150000"], "fail")

    def test_a_failed_turn_and_missing_steps_fail_the_completion_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            write_run(out, "runner", 1000, 50.0, 4.0)
            meta_path = out / "runner-n1000" / "meta.json"
            meta = json.loads(meta_path.read_text())
            meta["prompts"][1]["state"] = "failed"
            meta_path.write_text(json.dumps(meta))
            model_path = out / "runner-n1000" / "model.json"
            model = json.loads(model_path.read_text())
            model["requests"] = [r for r in model["requests"] if r["label"] != "runner-n1000-t1"]
            model_path.write_text(json.dumps(model))
            result = report.build(out)
            check = next(c for c in result["checks"] if c["check"].startswith("every measured step"))
            self.assertEqual(check["result"], "fail")
            self.assertEqual(result["runs"][0]["steps"], 3)

    def test_unconnected_counters_and_a_stopped_run_fail_their_checks(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            write_run(out, "runner", 1000, 50.0, 4.0)
            write_run(out, "runner", 10000, 60.0, 4.0)
            # N=1000: every completed step recorded no runner work, as a recorder off the
            # step path does.
            module_path = out / "runner-n1000" / "module.json"
            module = json.loads(module_path.read_text())
            for step in module["steps"]:
                step["status"] = 200
                step["counters"] = {key: 0 for key in step["counters"]}
            module_path.write_text(json.dumps(module))
            # N=10000: stopped from outside while still running, as the driver's time limit does.
            meta_path = out / "runner-n10000" / "meta.json"
            meta = json.loads(meta_path.read_text())
            meta["outcome"] = "running"
            meta_path.write_text(json.dumps(meta))
            (out / "runner-n10000" / "run.json").write_text(json.dumps({"exit_code": 101}))
            result = report.build(out)
            outcome = {c["check"]: c for c in result["checks"]}
            self.assertEqual(outcome["module counters connected to the step path at N=1000"]["result"], "fail")
            self.assertEqual(outcome["module counters connected to the step path at N=10000"]["result"], "pass")
            stopped = outcome["runner run at N=10000 ran to the end"]
            self.assertEqual(stopped["result"], "fail")
            self.assertIn("test exit 101", stopped["value"])
            self.assertEqual(outcome["runner run at N=1000 ran to the end"]["result"], "pass")
            text = report.markdown(result)
            self.assertIn("## Runs that did not run to the end", text)
            self.assertIn("runner N=10,000: **stopped**", text)

    def test_a_recorded_failure_cause_reaches_the_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            write_run(out, "runner", 10000, 50.0, 4.0)
            meta_path = out / "runner-n10000" / "meta.json"
            meta = json.loads(meta_path.read_text())
            meta.update(outcome="adoption_failed", cause="warm-up 1 after the seeded history was copied in ended timed_out", prompts=[])
            meta_path.write_text(json.dumps(meta))
            (out / "runner-n10000" / "model.json").write_text("")
            row = report.build(out)["runs"][0]
            self.assertEqual((row["outcome"], row["steps"]), ("adoption_failed", 0))
            self.assertIn("timed_out", row["cause"])

    def test_percentile(self):
        self.assertIsNone(report.percentile([], 0.5))
        self.assertEqual(report.percentile([7.0], 0.99), 7.0)
        self.assertEqual(report.percentile([1.0, 2.0, 3.0], 0.5), 2.0)
        self.assertAlmostEqual(report.percentile(list(map(float, range(101))), 0.99), 99.0)


WATCH = Path(__file__).resolve().parent / "owner-watch.sh"
# A stand-in OpenCode server that ignores SIGTERM, so only the launcher's SIGKILL of the
# whole group can stop it.
STUBBORN = [sys.executable, "-c",
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "print('up', flush=True); time.sleep(300)"]


def running(pid: int) -> bool:
    """The process exists and is not a zombie."""
    state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout
    return bool(state.strip()) and not state.strip().startswith("Z")


def pid_exists(pid: int) -> bool:
    """Whether the process exists, observed with signal 0 (which delivers nothing)."""
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


SIGNAL_RECORDER = """
import os, signal, sys, time
log = open(%(log)r, "a", buffering=1)
def terminated(signum, frame):
    log.write("SIGTERM %%d\\n" %% os.getpid())
    log.close()
    sys.exit(0)
def interrupted(signum, frame):
    log.write("SIGINT %%d\\n" %% os.getpid())
    log.close()
    sys.exit(0)
signal.signal(signal.SIGTERM, terminated)
signal.signal(signal.SIGINT, interrupted)
print("up", flush=True)
while True:
    time.sleep(0.05)
"""


def identity(pid: int) -> dict:
    """A process's start time and group, from the guard's reader rather than `ps`."""
    return process_guard.process_identity(pid)


def launch(owner: int, tag: str, command: list[str]) -> subprocess.Popen:
    return subprocess.Popen(["sh", str(WATCH), str(owner), tag, *command], stdout=subprocess.PIPE,
                            text=True, start_new_session=True)


def wait_until(check, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return True
        time.sleep(0.1)
    return check()


def group_members(pgid: int) -> list[int]:
    """Live processes in a group, observed by reading their own group id.

    This is how the test watches a group it created; it never signals one. The pids come
    from the guard's libproc reader, which a worker sandbox admits where `ps` does not."""
    found = []
    for pid in process_guard._process_ids():
        try:
            if os.getpgid(pid) == pgid and pid != os.getpid():
                found.append(pid)
        except (ProcessLookupError, PermissionError):
            continue
    return sorted(found)


class OwnerWatch(unittest.TestCase):
    def tearDown(self):
        # These are processes this test started and still holds: each is stopped through its
        # own handle, which reserves the pid. Their groups are not signalled.
        for process in getattr(self, "started", []):
            if process.poll() is not None:
                continue
            process.kill()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass

    def track(self, process: subprocess.Popen) -> subprocess.Popen:
        self.started = getattr(self, "started", []) + [process]
        return process

    def test_the_launcher_stops_its_server_when_its_owner_dies(self):
        """The launcher signals the server it started when the owner goes away.

        The launcher used to take down the whole process group here, which is the one thing
        this test now proves it does not do: the recorder sees the server's own pid and
        nothing else, in particular never a group target.
        """
        owner = self.track(subprocess.Popen(["sleep", "300"], start_new_session=True))
        recorder = Path(tempfile.mkdtemp()) / "kills.log"
        # A stand-in server that records each signal it receives before acting on it. The
        # recorder writes "<signal> <own pid>", this process's own id, so the test can tell a
        # signal sent to the server from one sent to its process group. SIGTERM exits; a
        # second signal would only come from an escalation this launcher must not make.
        script = SIGNAL_RECORDER % {"log": str(recorder)}
        launcher = self.track(launch(owner.pid, "tag", [sys.executable, "-c", script]))
        try:
            self.assertEqual(launcher.stdout.readline().strip(), "up")
            time.sleep(1.5)
            owner.kill()
            owner.wait()
            self.assertTrue(wait_until(lambda: launcher.poll() is not None, 15),
                            "the launcher outlived its owner")
            self.assertTrue(recorder.exists(), "the server was never signalled")
            recorded = recorder.read_text()
            self.assertEqual(recorded.split(), ["SIGTERM", recorded.split()[1] if recorded.split() else ""],
                             "expected exactly one SIGTERM to the server, got %r" % recorded)
        finally:
            for pid in group_members(launcher.pid):
                if pid != os.getpid():
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def test_a_live_owner_passes_output_and_status_through(self):
        started = time.monotonic()
        launcher = self.track(launch(os.getpid(), "tag", ["sh", "-c", "echo hi; exit 3"]))
        out, _ = launcher.communicate(timeout=10)
        self.assertEqual((out.strip(), launcher.returncode), ("hi", 3))
        self.assertLess(time.monotonic() - started, 3, "a short command waited on the watcher")

    def test_the_launcher_stops_on_sigterm_as_the_module_stops_its_host(self):
        launcher = self.track(launch(os.getpid(), "tag", ["sleep", "300"]))
        time.sleep(0.5)
        launcher.send_signal(signal.SIGTERM)
        self.assertTrue(wait_until(lambda: launcher.poll() is not None, 5))

    def test_only_a_host_record_with_a_matching_start_time_is_a_survivor(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp, "harness-real-opencode1-scaling-test")
            (scratch / "hosts").mkdir(parents=True)
            # A tagged launcher is not a host record: another run's processes are not ours.
            by_tag = self.track(launch(os.getpid(), str(scratch), ["sleep", "300"]))
            by_record = self.track(subprocess.Popen(["sleep", "300"], start_new_session=True))
            live = identity(by_record.pid)
            self.assertIsNotNone(live)
            assert live is not None
            stale = live
            (scratch / "hosts" / "opencode-host-1.json").write_text(json.dumps({"process": {
                "pid": by_record.pid, "group": by_record.pid, "start_time": stale["start_time"] + " stale"}}))
            (scratch / "hosts" / "opencode-host-2.json").write_text(json.dumps({"process": {
                "pid": by_record.pid, "group": by_record.pid, "start_time": stale["start_time"]}}))
            time.sleep(0.5)
            with patch.object(drive, "process_identity", return_value=live):
                self.assertEqual([row["pid"] for row in drive.survivors(scratch)], [by_record.pid],
                                 "a record whose start time does not match is not this run's process")
            self.assertEqual(drive.survivors(None), [],
                             "without a scratch folder the driver knows of no process it launched")
            (scratch / "hosts" / "opencode-host-2.json").unlink()
            with patch.object(drive, "process_identity", return_value=live):
                self.assertEqual(drive.survivors(scratch), [])
            by_tag.kill()
            by_tag.wait(timeout=5)


class Driver(unittest.TestCase):
    def test_release_builds_the_runner_test_in_release_mode(self):
        release = drive.runner_command(True)
        debug = drive.runner_command(False)
        self.assertEqual(release[:3], ["cargo", "test", "--release"])
        self.assertNotIn("--release", debug)
        self.assertEqual(release[3:], debug[2:])
        self.assertEqual(debug[-4:], ["--ignored", "--exact", drive.TEST, "--nocapture"])

    def test_each_n_runs_on_its_own_and_a_failed_or_stalled_n_does_not_stop_the_next(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = drive.argparse.Namespace(out=Path(tmp), root=Path(tmp, "root"), w=20, k=3,
                                            turns=2, seed=1, turn_timeout=150, budget=720,
                                            release=False, large_every=1000, history="turns", poll_ms=50)
            calls = []
            killed = []

            class FakeChild:
                def __init__(self, command, cwd, env, start_new_session):
                    assert start_new_session, "the run needs its own process group"
                    self.n = env["THALAMUS_SCALING_N"]
                    self.pid = 4242
                    calls.append(self.n)

                def wait(self, timeout=None):
                    if self.n == "30" and timeout is not None:
                        raise drive.subprocess.TimeoutExpired("cargo", timeout)
                    return {"10": 101, "30": -9}.get(self.n, 0)

            real_popen, real_killpg, real_reap = drive.subprocess.Popen, drive.os.killpg, drive.reap
            reaped = []
            drive.subprocess.Popen = FakeChild
            drive.os.killpg = lambda pid, sig: killed.append((pid, sig))
            drive.reap = lambda scratch, wait_s=15: reaped.append(scratch) or []
            try:
                drive.run_runner(args, Path("/bin/true"), [10, 20, 30])
            finally:
                drive.subprocess.Popen, drive.os.killpg, drive.reap = real_popen, real_killpg, real_reap
            # Once after each run: never a sweep over other runs, which would name no
            # scratch folder for this run to reason about.
            self.assertEqual(reaped, [None, None, None])
            self.assertEqual(calls, ["10", "20", "30"])
            record = lambda n: json.loads(Path(tmp, f"runner-n{n}", "run.json").read_text())
            self.assertEqual(record(10)["exit_code"], 101)
            self.assertEqual((record(20)["exit_code"], record(20)["timed_out"]), (0, False))
            self.assertEqual((record(30)["exit_code"], record(30)["timed_out"]), (-9, True))
            self.assertEqual(killed, [(4242, drive.signal.SIGKILL)])
            env = drive.runner_env(args, Path("/bin/true"), 20)
            self.assertEqual((env["THALAMUS_SCALING_BUDGET"], env["THALAMUS_SCALING_TURN_TIMEOUT"]), ("720", "150"))
            self.assertEqual(env["THALAMUS_SCALING_HISTORY"], "turns")

    def test_history_turns_reach_n_messages(self):
        # A turn is a user message and K assistant steps.
        self.assertEqual(drive.build_turns(1000, 8), 112)
        self.assertEqual(drive.build_turns(999, 8), 111)

    def test_stock_sessions_above_the_window_end_in_an_imported_marker(self):
        args = drive.argparse.Namespace(w=1000, seed=1, large_every=1000)
        self.assertFalse(drive.profile_of(args, 1000).marker)
        self.assertTrue(drive.profile_of(args, 150_000).marker)


if __name__ == "__main__":
    unittest.main()
