"""Regression tests for private process-group cleanup and stale PID validation."""
import io
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import process_guard  # noqa: E402
from process_guard import ProcessGroupManager, ensure_private_port, process_identity  # noqa: E402


CHILD = "import time; time.sleep(60)"


def child_command(runtime_dir):
    return [sys.executable, "-c", CHILD, str(runtime_dir)]


def group_is_gone(pgid):
    try:
        os.killpg(pgid, 0)
        return False
    except ProcessLookupError:
        return True


def process_ids_in_group(pgid):
    """The live processes in a group, by pid, so a test can watch them without signalling.

    Signal 0 on a group observes without delivering anything (see group_is_gone); this is
    the same observation limited to the group a fixture created."""
    if group_is_gone(pgid):
        return []
    found = []
    for pid in process_guard._process_ids():
        try:
            if os.getpgid(pid) == pgid and pid != os.getpid():
                found.append(pid)
        except (ProcessLookupError, PermissionError):
            continue
    return sorted(found)


class ProcessGuardTests(unittest.TestCase):
    def assert_exception_stops_host_group(self, host_kind):
        with tempfile.TemporaryDirectory(prefix="process-guard-test-") as folder:
            manager = ProcessGroupManager("test-" + host_kind, private_dir=Path(folder) / "private")
            child = None
            pgid = None
            with self.assertRaisesRegex(RuntimeError, "fixture failure"):
                with manager:
                    runtime = manager.new_runtime_dir()
                    child = manager.start(child_command(runtime), runtime_dir=runtime,
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                    pgid = os.getpgid(child.pid)
                    raise RuntimeError("fixture failure")
            assert child is not None
            assert pgid is not None
            self.assertEqual(child.wait(timeout=1), -signal.SIGTERM)
            self.assertTrue(group_is_gone(pgid), "%s process group survived exception cleanup" % host_kind)

    def test_opencode2_host_exception_stops_process_group(self):
        self.assert_exception_stops_host_group("opencode2")

    def test_pi_host_exception_stops_process_group(self):
        self.assert_exception_stops_host_group("pi")

    def assert_driver_signal_stops_host_group(self, signum):
        with tempfile.TemporaryDirectory(prefix="process-guard-signal-") as folder:
            private_dir = Path(folder) / "private"
            module_dir = Path(__file__).resolve().parent
            script = (
                "import signal, subprocess, sys\n"
                "from pathlib import Path\n"
                "sys.path.insert(0, %r)\n" % str(module_dir)
                + "from process_guard import ProcessGroupManager\n"
                + "manager = ProcessGroupManager('signal-test', private_dir=Path(%r))\n" % str(private_dir)
                + "runtime = manager.new_runtime_dir()\n"
                + "child = manager.start([sys.executable, '-c', %r, str(runtime)], runtime_dir=runtime, " % CHILD
                + "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
                + "print(child.pid, flush=True)\nsignal.pause()\n"
            )
            driver = subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, text=True)
            try:
                assert driver.stdout is not None
                ready, _, _ = select.select([driver.stdout], [], [], 10)
                self.assertTrue(ready, "signal test driver did not publish its child PID")
                child_pid = int(driver.stdout.readline())
                identity = process_identity(child_pid)
                self.assertIsNotNone(identity)
                assert identity is not None
                os.kill(driver.pid, signum)
                self.assertEqual(driver.wait(timeout=10), 128 + signum)
                self.assertTrue(group_is_gone(identity["pgid"]))
            finally:
                if driver.poll() is None:
                    os.kill(driver.pid, signal.SIGTERM)
                    driver.wait(timeout=10)
                if driver.stdout:
                    driver.stdout.close()
                if driver.stderr:
                    driver.stderr.close()

    def test_start_waits_for_the_child_to_reach_its_own_command(self):
        # Between fork and exec a fresh child still shows its parent's command line. On a
        # loaded machine that window outlasts process_identity's own retries, and start used
        # to give up there. Report the parent's command for the first reads, as such a child
        # would, and start must still record the host once its own command shows.
        real_identity = process_guard.process_identity
        reads = {"count": 0}

        def identity_before_exec(pid):
            reads["count"] += 1
            identity = real_identity(pid)
            if identity and reads["count"] <= 20:
                parent = [sys.executable, "-c", "pre-exec parent"]
                return dict(identity, argv=parent, command=" ".join(parent))
            return identity

        with tempfile.TemporaryDirectory(prefix="process-guard-exec-") as folder:
            with ProcessGroupManager("exec-window", private_dir=Path(folder) / "private") as manager:
                runtime = manager.new_runtime_dir()
                with patch.object(process_guard, "process_identity", side_effect=identity_before_exec):
                    child = manager.start(child_command(runtime), runtime_dir=runtime,
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                self.assertGreater(reads["count"], 20)
                self.assertIn(child.pid, manager.processes)

    def test_sigterm_driver_stops_host_group(self):
        self.assert_driver_signal_stops_host_group(signal.SIGTERM)

    def test_sigint_driver_stops_host_group(self):
        self.assert_driver_signal_stops_host_group(signal.SIGINT)

    def plant_process(self, private_dir, runtime_dir, command_runtime=None, executable=None):
        """A process the reaper may adopt: started under a private executable name.

        Only the executable's own path counts as proof that a run created a process, so a
        planted process has to look like a private launcher: argv[0] is a path inside the
        runtime directory and the interpreter it names is started through `executable`."""
        runtime_dir.mkdir(parents=True, exist_ok=True)
        launcher = runtime_dir / (Path(executable or sys.executable).name)
        if not launcher.exists():
            launcher.symlink_to(executable or sys.executable)
        argv = [str(launcher), "-c", CHILD, str(command_runtime or runtime_dir)]
        child = subprocess.Popen(argv, executable=executable, start_new_session=True,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        # Popen can return while the child still shows this interpreter's command line, its
        # exec not yet done replacing it. A record read then names this interpreter, which
        # the reaper rightly refuses as not the run's, and the child is never signalled.
        # Read the identity once the child runs its own command, as the manager's own launch
        # does (_launched_identity). Popen has seen the exec succeed, so that comes for sure.
        while True:
            identity = process_identity(child.pid)
            if identity and identity["argv"][:1] == [str(launcher)] and identity["pgid"] == child.pid:
                break
            self.assertIsNone(child.poll(), "the planted process exited before running its own command")
            time.sleep(0.01)
        return child, {"pid": child.pid, "pgid": identity["pgid"], "start_time": identity["start_time"],
                       "runtime_dir": str(runtime_dir), "origin": "external",
                       "executable": identity["argv"][0]}

    def run_reaper(self, private_dir, records):
        ledger = private_dir / "host-process-ledger.json"
        if not isinstance(records, list):
            records = [records]
        ledger.write_text(json.dumps(records))
        os.chmod(ledger, 0o600)
        return ProcessGroupManager("reaper-test", private_dir=private_dir)

    def test_private_port_guard_rejects_operator_port(self):
        with self.assertRaisesRegex(ValueError, "9999"):
            ensure_private_port(9999)
        ensure_private_port(9998)

    def test_track_external_waits_for_the_process_to_run_its_own_code(self):
        # The gate once failed here: tracking a process right after Popen read it before
        # exec, while it still showed this interpreter rather than its private executable.
        # Report the parent's command for the first reads, as such a process would.
        real_identity = process_guard.process_identity
        reads = {"count": 0}

        def identity_before_exec(pid):
            reads["count"] += 1
            identity = real_identity(pid)
            if identity and reads["count"] <= 20:
                parent = [sys.executable, "-c", "pre-exec parent"]
                return dict(identity, argv=parent, command=" ".join(parent))
            return identity

        with tempfile.TemporaryDirectory(prefix="process-guard-external-exec-") as folder:
            manager = ProcessGroupManager("external-exec", private_dir=Path(folder) / "private")
            runtime = manager.new_runtime_dir()
            child = subprocess.Popen([str(runtime / "private-sleeper"), "-c", CHILD, str(runtime)],
                                     executable=sys.executable, start_new_session=True,
                                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                with patch.object(process_guard, "process_identity", side_effect=identity_before_exec):
                    record = manager.track_external(child.pid, runtime)
                self.assertGreater(reads["count"], 20)
                self.assertEqual(record["pid"], child.pid)
            finally:
                child.terminate()
                child.wait(timeout=5)
                manager.close()

    def test_external_runtime_process_is_recorded_and_reaped(self):
        with tempfile.TemporaryDirectory(prefix="process-guard-external-") as folder:
            private_dir = Path(folder) / "private"
            manager = ProcessGroupManager("external-test", private_dir=private_dir)
            runtime = manager.new_runtime_dir()
            alias = runtime / "private-sleeper"
            child = subprocess.Popen([str(alias), "-c", CHILD, str(runtime)], executable=sys.executable,
                                     start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            record = manager.track_external(child.pid, runtime)
            self.assertEqual(record["pid"], child.pid)
            waiter = threading.Thread(target=child.wait)
            waiter.start()
            manager.stop_external(child.pid)
            waiter.join(timeout=1)
            self.assertFalse(waiter.is_alive(), "test driver did not reap the external child")
            self.assertEqual(child.returncode, -signal.SIGTERM)
            self.assertTrue(group_is_gone(record["pgid"]))
            manager.close()

    def test_host_exit_reports_unproved_group_members_instead_of_killing_them(self):
        # A host's child is found by a process-table scan. That proves nothing about the
        # group it sits in, so the manager reports what it cannot prove and signals nothing.
        with tempfile.TemporaryDirectory(prefix="process-guard-descendant-") as folder:
            manager = ProcessGroupManager("descendant-test", private_dir=Path(folder) / "private")
            runtime = manager.new_runtime_dir()
            launcher = runtime / "private-sleeper"
            launcher.symlink_to(sys.executable)
            launch_descendant = ("import subprocess, sys, time; subprocess.Popen([sys.argv[2], '300'], executable=sys.executable, "
                                 "start_new_session=True); time.sleep(1.5)")
            host = manager.start([sys.executable, "-c", launch_descendant, str(runtime), str(launcher)],
                                 runtime_dir=runtime, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            pgid = host.pid
            try:
                self.assertEqual(host.wait(timeout=5), 0)
                with patch.object(process_guard, "_group_exists", return_value=True), \
                     patch.object(process_guard, "_group_has_runtime_member", return_value=True), \
                     patch.object(process_guard, "_terminate_record") as terminate, \
                     patch.object(process_guard, "_signal_process") as signal_process, \
                     patch.object(process_guard.os, "kill", wraps=os.kill) as kill, \
                     patch.object(process_guard.os, "killpg", wraps=os.killpg) as killpg:
                    manager.stop(host)
                terminate.assert_not_called()
                signal_process.assert_not_called()
                kill.assert_not_called()
                killpg.assert_not_called()
                self.assertEqual([row["pid"] for row in manager.unproven], [pgid])
            finally:
                for pid in process_ids_in_group(pgid):
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                manager.close()

    def test_startup_reaper_resolves_runtime_symlink_and_spares_wrong_start_time(self):
        with tempfile.TemporaryDirectory(prefix="process-guard-reaper-") as folder:
            private_dir = Path(folder) / "private"
            manager = ProcessGroupManager("reaper-test", private_dir=private_dir)
            manager.close()
            runtime = private_dir / "old-run"
            runtime_alias = private_dir / "runtime-link"
            runtime_alias.symlink_to(runtime, target_is_directory=True)
            matching_child, matching_record = self.plant_process(private_dir, runtime, runtime_alias)
            wrong_runtime = private_dir / "wrong-start-run"
            wrong_child, wrong_record = self.plant_process(private_dir, wrong_runtime)
            wrong_record["start_time"] += " not-the-recorded-start"
            waiter = threading.Thread(target=matching_child.wait)
            waiter.start()
            reaper = self.run_reaper(private_dir, [matching_record, wrong_record])
            try:
                waiter.join(timeout=1)
                self.assertFalse(waiter.is_alive(), "test driver did not reap the symlinked child")
                self.assertEqual(matching_child.returncode, -signal.SIGTERM)
                self.assertTrue(group_is_gone(matching_record["pgid"]))
                self.assertIsNone(wrong_child.poll(), "a PID with a mismatched start time must not be signaled")
            finally:
                self.stop_planted_child(matching_child)
                self.stop_planted_child(wrong_child)
                reaper.close()

    def test_startup_reaper_preserves_pid_with_different_command_line(self):
        with tempfile.TemporaryDirectory(prefix="process-guard-reaper-") as folder:
            private_dir = Path(folder) / "private"
            manager = ProcessGroupManager("reaper-test", private_dir=private_dir)
            manager.close()
            runtime = private_dir / "recorded-run"
            other_runtime = private_dir / "different-run"
            # The record names a runtime the process's own executable does not come from.
            child, record = self.plant_process(private_dir, runtime)
            record["runtime_dir"] = str(other_runtime)
            reaper = self.run_reaper(private_dir, record)
            self.assertIsNone(child.poll(), "a PID whose executable is outside the recorded runtime must not be signaled")
            self.stop_planted_child(child)
            reaper.close()

    @staticmethod
    def stop_planted_child(child):
        try:
            os.killpg(child.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait(timeout=1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
