import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import linux_resource_watchdog as guard


class FakeProc:
    def __init__(self, root):
        self.root = Path(root)
        (self.root / "meminfo").write_text("MemAvailable: 67108864 kB\n")

    def process(self, pid, parent, name="python3", rss=1, state="S", argv=None):
        directory = self.root / str(pid)
        directory.mkdir()
        fields = [state, str(parent)] + ["0"] * 19 + [str(rss)]
        (directory / "stat").write_text(f"{pid} ({name}) " + " ".join(fields))
        (directory / "cmdline").write_bytes((argv or name).encode() + b"\0serve\0")


class DescendantTests(unittest.TestCase):
    def test_parent_walk_excludes_other_jobs_cycles_orphans_and_zombies(self):
        with tempfile.TemporaryDirectory() as root:
            proc = FakeProc(root)
            proc.process(100, 1)
            proc.process(101, 100, "cargo")
            proc.process(102, 101, "opencode", rss=3)
            proc.process(103, 102, "opencode", rss=4)
            proc.process(104, 100, "opencode", state="Z", rss=999)
            proc.process(200, 1, "opencode", rss=999)
            proc.process(201, 200, "opencode", rss=999)
            proc.process(300, 301, "opencode", rss=999)
            proc.process(301, 300, "opencode", rss=999)
            proc.process(400, 9999, "opencode", rss=999)
            # An unrelated process's command line must not be read/classified.
            (Path(root) / "200/cmdline").unlink()
            (Path(root) / "200/cmdline").mkdir()
            measurement = guard.sample(100, Path(root))
            self.assertEqual(measurement["servers"], 2)
            self.assertEqual(measurement["rss_bytes"], 8 * os.sysconf("SC_PAGE_SIZE"))
            self.assertEqual({p["pid"] for p in measurement["largest"]}, {101, 102, 103})

    def test_stat_comm_parentheses_and_disappearing_process(self):
        with tempfile.TemporaryDirectory() as root:
            proc = FakeProc(root)
            proc.process(10, 1)
            proc.process(11, 10, "odd (name) here)", rss=7, argv="/private/opencode")
            (Path(root) / "12").mkdir()
            measurement = guard.sample(10, Path(root))
            self.assertEqual(measurement["servers"], 1)
            self.assertEqual(measurement["rss_bytes"], 7 * os.sysconf("SC_PAGE_SIZE"))
            self.assertEqual(measurement["available_bytes"], 64 * 1024**3)

    def test_missing_root_fails_closed(self):
        with tempfile.TemporaryDirectory() as root:
            FakeProc(root)
            with self.assertRaisesRegex(RuntimeError, "root is absent"):
                guard.sample(10, Path(root))

    def test_fake_proc_tree_crosses_all_three_caps(self):
        with tempfile.TemporaryDirectory() as root:
            proc = FakeProc(root)
            proc.process(100, 1)
            for pid in range(101, 126):
                proc.process(pid, 100, "opencode", rss=1)
            proc.process(126, 100, "daemon", rss=16 * 1024**3 // os.sysconf("SC_PAGE_SIZE"))
            (Path(root) / "meminfo").write_text("MemAvailable: 15728640 kB\n")
            self.assertEqual(guard.cap_reasons(guard.sample(100, Path(root))),
                             ["opencode_servers", "descendant_rss", "machine_available_memory"])


class CapTests(unittest.TestCase):
    def test_fixed_caps_and_poll_interval(self):
        self.assertEqual(guard.MAX_OPENCODE_SERVERS, 24)
        self.assertEqual(guard.MAX_DESCENDANT_RSS_BYTES, 16 * 1024**3)
        self.assertEqual(guard.MIN_AVAILABLE_MEMORY_BYTES, 16 * 1024**3)
        self.assertEqual(guard.POLL_INTERVAL_SECONDS, 5)

    def measurement(self, **changes):
        return {"servers": guard.MAX_OPENCODE_SERVERS,
                "rss_bytes": guard.MAX_DESCENDANT_RSS_BYTES,
                "available_bytes": guard.MIN_AVAILABLE_MEMORY_BYTES, **changes}

    def test_exact_limits_are_allowed(self):
        self.assertEqual(guard.cap_reasons(self.measurement()), [])

    def test_server_count_cap(self):
        self.assertEqual(guard.cap_reasons(self.measurement(servers=25)), ["opencode_servers"])

    def test_descendant_rss_cap(self):
        self.assertEqual(guard.cap_reasons(self.measurement(rss_bytes=16 * 1024**3 + 1)),
                         ["descendant_rss"])

    def test_machine_available_memory_cap(self):
        self.assertEqual(guard.cap_reasons(self.measurement(available_bytes=16 * 1024**3 - 1)),
                         ["machine_available_memory"])

    def test_all_cap_reasons_are_reported(self):
        self.assertEqual(guard.cap_reasons(self.measurement(
            servers=25, rss_bytes=16 * 1024**3 + 1, available_bytes=0)),
            ["opencode_servers", "descendant_rss", "machine_available_memory"])

    def test_case_start_samples_the_case_not_the_command(self):
        events = []
        observer = guard.CaseObserver("cargo test", lambda *event: events.append(event))
        with patch.object(guard, "sample", return_value={"servers": 7}):
            observer.feed("KIT_CASE_ST")
            observer.feed("ART growth-case\n")
            observer.feed("test real_case ... ")
        self.assertEqual([detail["case"] for _, detail in events], ["growth-case", "real_case"])
        self.assertEqual([detail["servers"] for _, detail in events], [7, 7])

    def test_case_end_reports_peak_and_next_case_resets_it(self):
        events = []
        observer = guard.CaseObserver("startup", lambda *event: events.append(event),
                                      measure=lambda: {"servers": 0})
        observer.feed("KIT_CASE_START first\n")
        observer.record({"servers": 13})
        observer.feed("KIT_CASE_END first\nKIT_CASE_START second\nKIT_CASE_END second\n")
        peaks = [detail for name, detail in events if name == "KIT_CASE_SERVER_PEAK"]
        self.assertEqual(peaks, [{"case": "first", "peak_servers": 13},
                                 {"case": "second", "peak_servers": 0}])

    def test_nextest_and_unittest_case_starts(self):
        events = []
        observer = guard.CaseObserver("startup", lambda *event: events.append(event),
                                      measure=lambda: {"servers": 3})
        observer.feed(" START [         ] (1/2) integration::case_a\n")
        observer.feed("test_turn (__main__.Live.test_turn) ... ")
        self.assertEqual([detail["case"] for _, detail in events],
                         ["(1/2) integration::case_a", "test_turn (__main__.Live.test_turn)"])

    def test_stop_ladder_only_targets_the_popen_child(self):
        child = Mock()
        child.poll.return_value = None
        child.wait.side_effect = [subprocess.TimeoutExpired("kit", 5), 0]
        guard.stop_child(child)
        child.terminate.assert_called_once_with()
        child.kill.assert_called_once_with()
        self.assertEqual(child.wait.call_count, 2)

    def test_bootstrap_skips_only_its_own_direct_watchdog_parent(self):
        with patch.object(guard.sys, "platform", "linux"), patch.object(guard.os, "execv") as execute:
            with patch.dict(os.environ, {"KIT_RESOURCE_WATCHDOG_PID": str(os.getppid())}):
                guard.guard_entrypoint(__file__, "bootstrap-test")
                execute.assert_not_called()
            with patch.dict(os.environ, {"KIT_RESOURCE_WATCHDOG_PID": "-1"}):
                guard.guard_entrypoint(__file__, "bootstrap-test")
                execute.assert_called_once()
                self.assertIn(str(Path(__file__).resolve()), execute.call_args.args[1])


@unittest.skipUnless(sys.platform.startswith("linux"), "requires Linux /proc")
class StandInTests(unittest.TestCase):
    def test_live_tree_crosses_cap_only_direct_child_is_signalled(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = Path(__file__).with_name("linux_resource_standin.py")
            # This is a sibling of the watchdog, not part of its job subtree.
            outside = subprocess.Popen([sys.executable, str(fixture), "server", str(root / "outside")],
                                       stdin=subprocess.PIPE, stdout=subprocess.DEVNULL)
            try:
                log = root / "guard.log"
                result = subprocess.run(
                    [sys.executable, str(fixture), "watchdog", str(root)],
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=25)
                self.assertEqual(result.returncode, guard.RESOURCE_CAP_EXIT, result.stdout)
                caps = [json.loads(line.split(" ", 1)[1]) for line in log.read_text().splitlines()
                        if line.startswith("KIT_RESOURCE_CAP ")]
                self.assertEqual(len(caps), 1, result.stdout)
                self.assertEqual(caps[0]["reasons"], ["opencode_servers"], result.stdout)
                self.assertEqual(caps[0]["servers"], 25, result.stdout)
                self.assertEqual(caps[0]["case"], "stand-in-growth", result.stdout)
                self.assertTrue(caps[0]["largest"], result.stdout)
                self.assertIn('KIT_SERVER_COUNT {"', result.stdout)
                self.assertEqual((root / "kit.signal").read_text(), "SIGTERM")
                for name in ["worker"] + [f"server-{n}" for n in range(25)]:
                    self.assertEqual((root / f"{name}.exit").read_text(),
                                     "orphaned" if name == "worker" else "eof")
                    self.assertFalse((root / f"{name}.signal").exists())
                    pid = int((root / f"{name}.pid").read_text())
                    self.assertFalse(Path(f"/proc/{pid}").exists(), f"survivor: {name} pid={pid}")
                self.assertIsNone(outside.poll(), "another job's server was terminated")
                self.assertFalse((root / "outside.signal").exists())
                print("STANDIN_PROOF " + json.dumps({"cap": caps[0], "case_survivors": 0,
                                                     "outside_alive": True,
                                                     "server_signals": 0}, sort_keys=True))
            finally:
                assert outside.stdin is not None
                outside.stdin.close()
                outside.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
