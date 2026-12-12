"""Check placement decisions with scratch repositories and fake executables.

The boundary metadata check reads the current checkout's manifest.
"""
import json
import gzip
from pathlib import Path
import os
import shlex
import subprocess
import tempfile
import unittest


HELPER = Path(__file__).resolve().parents[1] / "scripts/stage-compatibility.sh"
EXTRACTOR = HELPER.with_name("extract-pinned-tree.sh")
EXECUTABLE_WRITER = HELPER.parents[1] / "tests/support/executable.sh"


class Staging(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def script(self, name, text):
        path = self.root / name
        subprocess.run(
            ["/bin/sh", str(EXECUTABLE_WRITER), str(path)],
            input=("#!/bin/sh\n" + text).encode(), check=True,
        )
        return str(path)

    def shell(self, command, **env):
        return subprocess.run(
            ["bash", "-c", f"set -euo pipefail; source {shlex.quote(str(HELPER))}; {command}"],
            text=True, capture_output=True, env={**os.environ, **env}, cwd=self.root,
        )

    def test_terminal_routes_after_busy_wait_and_keeps_gate_arguments(self):
        status = self.script("status", 'echo status >> "$EVENTS"; exit 1\n')
        placer = self.script("place", 'printf "place %s\\n" "$*" >> "$EVENTS"\n')
        events = self.root / "events"
        result = self.shell(
            f"stage_place terminal {status} {placer} thalamus-harness /card --marker needle --control known --tool-defs unchanged",
            STAGE_IDLE_WAIT_SECONDS="0", EVENTS=str(events),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(events.read_text().splitlines(), [
            "status", "place --module thalamus-harness --staged /card --terminal --marker needle --control known --tool-defs unchanged --place",
        ])

    def test_restart_skips_idle_wait_and_does_not_stop_survivors(self):
        status = self.script("status", "exit 99\n")
        placer = self.script("place", 'printf "%s\\n" "$*"\n')
        result = self.shell(f"stage_place restart {status} {placer} thalamus-harness /card")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("--terminal", result.stdout)
        self.assertIn("--place", result.stdout)

    def test_busy_default_wait_is_bounded_at_two_minutes(self):
        events = self.root / "events"
        placer = self.script("place", 'echo place >> "$EVENTS"\n')
        result = self.shell(
            'unset STAGE_IDLE_WAIT_SECONDS; ticks=0; SECONDS=0; '
            'busy() { SECONDS=$ticks; echo status >> "$EVENTS"; return 1; }; '
            'sleep() { ticks=$((ticks + 1)); }; '
            f'stage_place terminal busy {placer} thalamus-harness /card',
            EVENTS=str(events),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(events.read_text().splitlines(), ["status"] * 121 + ["place"])

    def test_a_measurement_refusal_never_reaches_placement(self):
        placer = self.script("place", "exit 99\n")
        result = self.shell(f"stage_place refused false {placer} thalamus-harness /card")
        self.assertEqual(result.returncode, 1)
        self.assertIn("could not measure", result.stderr)

    def test_status_requires_an_explicit_zero_count(self):
        ck = self.script("ck", 'printf "%s\\n" "$REPLY"\n')
        for reply, expected in [
            ({"metrics": {"placement_live_runs": 0}}, 0),
            ({"metrics": {"placement_live_runs": 2}}, 1),
            ({"metrics": {"placement_live_runs": None}}, 1),
            ({"metrics": {"placement_live_runs": False}}, 1),
            ({"metrics": {}}, 1),
        ]:
            with self.subTest(reply=reply):
                result = self.shell("stage_status_idle", STAGE_CK=ck, REPLY=json.dumps(reply))
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_digest_decision_passes_only_holder_and_configuration_paths(self):
        candidate = self.script("candidate", 'printf "%s\\n" "$THALAMUS_HARNESS_CONFIG" "$@"\n')
        result = self.shell(f"stage_digest_decision {candidate} /candidate /card/config.json /incumbent")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), [
            "/card/config.json", "stage-compatibility", "--holders", "/incumbent/holders", "--data", "/candidate",
        ])

    def test_a_replaced_host_ends_only_its_own_turns_at_a_restart(self):
        def explain(decision):
            return subprocess.run(
                ["bash", "-c", f"set -euo pipefail; source {shlex.quote(str(HELPER))}; stage_explain_decision"],
                input=json.dumps(decision), text=True, capture_output=True, cwd=self.root,
            )
        replaced = explain({"placement": "restart", "replaced": ["pi-head-demo: plugin digest a differs from this build's b"],
                            "flagged": [], "protocols": [], "digests": [], "unmeasured": []})
        self.assertEqual(replaced.returncode, 0, replaced.stderr)
        self.assertEqual(replaced.stdout.splitlines(), [
            "restart replaces a host: pi-head-demo: plugin digest a differs from this build's b; its turns end at the restart",
            "every other kept host and its turns go on across the restart",
        ])
        kept = explain({"placement": "restart", "replaced": [], "flagged": []})
        self.assertEqual(kept.stdout.splitlines(), ["every kept host and its turns go on across the restart"])
        terminal = explain({"placement": "terminal", "protocols": ["opencode2: holder protocol x isn't served"], "digests": []})
        self.assertEqual(terminal.returncode, 0, terminal.stderr)
        self.assertIn("a terminal placement ends every turn and every kept host", terminal.stdout)
        self.assertEqual(explain({"placement": "refused"}).returncode, 1)

    def test_boundary_is_ancestry_based_and_crossings_are_terminal_in_both_directions(self):
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=self.root, text=True).strip()
        git("init", "-q")
        git("config", "user.name", "fixture")
        git("config", "user.email", "fixture@example.invalid")
        def commit(text):
            (self.root / "file").write_text(text)
            git("add", "file")
            git("commit", "-qm", text)
            return git("rev-parse", "HEAD")
        old = commit("old")
        boundary = commit("pid-only")
        new = commit("new")
        for running, incoming, expected in [(old, new, 0), (new, old, 0), (new, boundary, 1), (old, old, 1)]:
            with self.subTest(running=running, incoming=incoming):
                result = self.shell(f"stage_crosses_slice_two {self.root} {running} {incoming} {boundary}")
                self.assertEqual(result.returncode, expected, result.stderr)
        result = self.shell(f"stage_crosses_slice_two {self.root} missing {new} {boundary}")
        self.assertEqual(result.returncode, 2)

    def test_boundary_metadata_is_not_the_production_rollback_pin(self):
        result = self.shell(f"stage_boundary {shlex.quote(str(HELPER.parents[1]))}")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "7d5228391fb1f8df2e42f01768b0fe2c23bf10f4")

    def test_staging_refuses_an_executable_with_the_test_only_handoff_barrier(self):
        image = self.root / "image"
        image.write_bytes(b"production image")
        command = f"stage_refuse_test_hooks {shlex.quote(str(image))}"
        self.assertEqual(self.shell(command).returncode, 0)
        image.write_bytes(b"production image restart-survival-handoff-barrier/v1")
        refused = self.shell(command)
        self.assertEqual(refused.returncode, 1)
        self.assertIn("test-only send handoff barrier", refused.stderr)
        image.write_bytes(b"production image restart-survival-host-audit/v1")
        refused = self.shell(command)
        self.assertEqual(refused.returncode, 1)
        self.assertIn("test-only holder host-call recorder", refused.stderr)
        image.write_bytes(b"production image restart-survival-grant-witness/v1")
        refused = self.shell(command)
        self.assertEqual(refused.returncode, 1)
        self.assertIn("test-only instance grant witness", refused.stderr)

    def test_staging_refuses_an_executable_a_test_feature_left_strings_in(self):
        image = self.root / "image"
        command = f"stage_refuse_test_hooks {shlex.quote(str(image))}"
        for marker, name in [
            (b"THALAMUS_TEST_HOLDER_OVERRIDE", "holder test override"),
            (b"read_grant_for_test", "holder read-grant command"),
            (b"harness.test_read_grant", "private read-grant query"),
            (b"THALAMUS_RUNNER_CRASH_DIR", "runner crash points"),
            (b"THALAMUS_RESTART_HANDOFF_DIR", "runner handoff barrier folder"),
            (b"runner-model-inputs.jsonl", "runner model-input capture"),
        ]:
            image.write_bytes(b"production image")
            self.assertEqual(self.shell(command).returncode, 0)
            image.write_bytes(b"production image " + marker + b" more")
            refused = self.shell(command)
            self.assertEqual(refused.returncode, 1, marker)
            self.assertIn("test-only " + name, refused.stderr)


class ArchivedTree(unittest.TestCase):
    def test_archive_recreates_the_pin_including_tracked_ignored_lockfiles(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            source.mkdir()
            def git(*args):
                return subprocess.check_output(["git", "-C", str(source), *args])
            git("init", "-q")
            git("config", "user.name", "fixture")
            git("config", "user.email", "fixture@example.invalid")
            (source / "package-lock.json").write_text("pinned lock\n")
            git("add", "package-lock.json")
            (source / ".gitignore").write_text("package-lock.json\n")
            git("add", ".gitignore")
            git("commit", "-qm", "source pin")
            revision = git("rev-parse", "HEAD").decode().strip()
            archive = root / "source.tar.gz"
            archive.write_bytes(gzip.compress(git("archive", revision)))
            commit = root / "source.commit"
            commit.write_bytes(git("cat-file", "commit", revision))
            destination = root / "extracted"
            result = subprocess.run(["bash", str(EXTRACTOR), str(archive), str(commit), str(destination), revision], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((destination / "package-lock.json").read_text(), "pinned lock\n")
            self.assertEqual(subprocess.check_output(["git", "-C", str(destination), "rev-parse", "HEAD"]).decode().strip(), revision)
            self.assertEqual(subprocess.check_output(["git", "-C", str(destination), "status", "--porcelain"]), b"")
            refused = subprocess.run(["bash", str(EXTRACTOR), str(archive), str(commit), str(root / "wrong"), "0" * 40], capture_output=True, text=True)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("commit object differs from pin", refused.stderr)


if __name__ == "__main__":
    unittest.main()
