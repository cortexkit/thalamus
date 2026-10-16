"""Regression tests for private process-group cleanup and stale PID validation."""
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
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

    def test_opencode1_host_exception_stops_process_group(self):
        self.assert_exception_stops_host_group("opencode1")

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

    def test_sigterm_driver_stops_host_group(self):
        self.assert_driver_signal_stops_host_group(signal.SIGTERM)

    def test_sigint_driver_stops_host_group(self):
        self.assert_driver_signal_stops_host_group(signal.SIGINT)

    def plant_process(self, private_dir, runtime_dir, command_runtime=None):
        runtime_dir.mkdir(parents=True, exist_ok=True)
        argv = child_command(command_runtime or runtime_dir)
        child = subprocess.Popen(argv, start_new_session=True,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        identity = process_identity(child.pid)
        self.assertIsNotNone(identity)
        assert identity is not None
        return child, {"pid": child.pid, "pgid": identity["pgid"], "start_time": identity["start_time"],
                       "runtime_dir": str(runtime_dir)}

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

    def test_host_exit_stops_remaining_private_group_members(self):
        with tempfile.TemporaryDirectory(prefix="process-guard-descendant-") as folder:
            manager = ProcessGroupManager("descendant-test", private_dir=Path(folder) / "private")
            runtime = manager.new_runtime_dir()
            launch_descendant = "import subprocess, sys, time; subprocess.Popen([sys.executable, '-c', %r, sys.argv[1]]); time.sleep(.1)" % CHILD
            host = manager.start([sys.executable, "-c", launch_descendant, str(runtime)], runtime_dir=runtime,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            pgid = host.pid
            self.assertEqual(host.wait(timeout=2), 0)
            manager.stop(host)
            self.assertTrue(group_is_gone(pgid), "private child survived its leader")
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
            child, record = self.plant_process(private_dir, runtime, other_runtime)
            reaper = self.run_reaper(private_dir, record)
            self.assertIsNone(child.poll(), "a PID whose command omits the runtime must not be signaled")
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
