#!/usr/bin/env python3
"""Gate checks that do not need worktrees, compilers or build-server jobs."""

from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import gate_parallel as gate


SHA = "1234567890abcdef1234567890abcdef12345678"


def passing():
    return {part: (f"steps passed\nGATE_PART_OK {part} {SHA}\n", 0) for part in gate.NAMES}


class LauncherPaths(unittest.TestCase):
    def test_defaults_are_relative_to_the_checkout_and_overrides_still_work(self):
        launcher = Path(__file__).with_name("gate-parallel.sh").resolve()
        repo = launcher.parent.parent
        with tempfile.TemporaryDirectory() as directory:
            # Resolved, because a temporary folder can sit behind a symlink (macOS /var).
            cwd = Path(directory).resolve()
            # Capture the launcher arguments without invoking any build-server jobs.
            python = cwd / "python3"
            python.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
            python.chmod(0o700)
            env = {**os.environ, "PATH": f"{cwd}:{os.defpath}", "HOME": str(cwd)}
            env.pop("GATE_PART_ROOT", None)

            def launch(args, env):
                result = subprocess.run(["bash", str(launcher), SHA, *args],
                                        cwd=cwd, env=env, capture_output=True, text=True, check=True)
                helper, sha, sibling, root = result.stdout.splitlines()
                self.assertEqual(Path(helper), launcher.with_name("gate_parallel.py"))
                self.assertEqual(sha, SHA)
                return (cwd / sibling).resolve(), (cwd / root).resolve()

            self.assertEqual(launch([], env),
                             ((repo.parent / "subconscious").resolve(), repo.parent.resolve()))
            self.assertEqual(launch(["source checkout"], {**env, "GATE_PART_ROOT": "scratch checkout"}),
                             (cwd / "source checkout", cwd / "scratch checkout"))


class SerialCommandDiscovery(unittest.TestCase):
    def run_plugins(self, ci_text, stubs=None):
        script = Path(__file__).with_name("gate.sh").resolve()
        with tempfile.TemporaryDirectory() as directory:
            cwd = Path(directory)
            ci = cwd / ".github/workflows/ci.yml"
            ci.parent.mkdir(parents=True)
            ci.write_text(ci_text)
            executables = {
                "git": f'[ "$1" != rev-parse ] || echo {SHA}',
                "npm": "exit 0",
                "node": "exit 0",
                "python3": "exit 0",
                **(stubs or {}),
            }
            for name, body in executables.items():
                path = cwd / name
                path.write_text(f"#!/bin/sh\n{body}\n")
                path.chmod(0o700)
            env = {**os.environ, "PATH": f"{cwd}:{os.defpath}", "TMPDIR": str(cwd)}
            return subprocess.run(["bash", str(script), SHA, str(cwd), "plugins"],
                                  cwd=cwd, env=env, capture_output=True, text=True)

    def assert_discovery_failed(self, result, suite):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(f"FAILED: discovering {suite} commands", result.stdout)
        self.assertNotIn("GATE_PART_OK", result.stdout)

    def test_missing_ci_commands_fail_the_gate(self):
        for ci, suite in (("", "Node test"),
                          ("run: node --test smoke.js\n"
                           "run: python3 -m unittest probes/test_pin_reachability.py\n",
                           "Python unittest")):
            with self.subTest(suite=suite):
                self.assert_discovery_failed(self.run_plugins(ci), suite)

    def test_extraction_error_fails_even_with_discovered_commands(self):
        ci = "run: node --test smoke.js\nrun: python3 -m unittest probes.test_example\n"
        grep = '/usr/bin/grep "$@"; if [ "$1" = -oE ]; then exit 2; fi'
        self.assert_discovery_failed(self.run_plugins(ci, {"grep": grep}), "Node test")


class PassLines(unittest.TestCase):
    def test_all_parts_at_exact_commit_pass(self):
        self.assertEqual(gate.summarize(passing(), SHA), [])

    def test_wrong_sha_fails_and_names_part(self):
        results = passing()
        results["lint"] = ("GATE_PART_OK lint " + "0" * 40, 0)
        self.assertIn("lint:", "\n".join(gate.summarize(results, SHA)))

    def test_missing_part_result_or_marker_fails(self):
        for value in (None, ("lint passed", 0)):
            results = passing()
            if value is None:
                del results["lint"]
            else:
                results["lint"] = value
            with self.subTest(value=value):
                self.assertIn("lint:", "\n".join(gate.summarize(results, SHA)))

    def test_duplicate_marker_in_same_job_fails(self):
        results = passing()
        text, status = results["tests"]
        results["tests"] = (text + text, status)
        self.assertIn("tests:", "\n".join(gate.summarize(results, SHA)))

    def test_foreign_or_unknown_marker_in_any_job_fails(self):
        for foreign in ("daemon", "unknown"):
            results = passing()
            text, status = results["tests"]
            results["tests"] = (text + f"GATE_PART_OK {foreign} {SHA}\n", status)
            with self.subTest(foreign=foreign):
                self.assertIn("tests:", "\n".join(gate.summarize(results, SHA)))

    def test_crossed_part_markers_fail(self):
        results = passing()
        results["lint"], results["tests"] = results["tests"], results["lint"]
        self.assertEqual(len(gate.summarize(results, SHA)), 2)

    def test_unknown_result_fails(self):
        results = passing()
        results["extra"] = (f"GATE_PART_OK extra {SHA}", 0)
        self.assertIn("extra: unknown part", gate.summarize(results, SHA))

    def test_nonzero_exit_even_with_marker_fails(self):
        for status in (1, 101, 200, 201, 202, 204, -9):
            results = passing()
            text, _ = results["daemon"]
            results["daemon"] = (text, status)
            with self.subTest(status=status):
                self.assertIn(f"daemon: job failed (exit {status})", gate.summarize(results, SHA))

    def test_malformed_marker_and_whole_gate_marker_fail(self):
        for text in (f"GATE_PART_OK lint {SHA} trailing", f"GATE_PART_OK lint {SHA} ",
                     f" GATE_PART_OK lint {SHA}", f"GATE_PART_OK\n",
                     f"GATE_PART_OK lint {SHA}\nLINUX_GATE_OK {SHA}"):
            with self.subTest(text=text):
                self.assertTrue(gate.verdict("lint", SHA, text, 0))


class Preflight(unittest.TestCase):
    def setUp(self):
        self.repo = str(Path("/repository").resolve())
        self.common = str(Path(self.repo, ".git"))
        self.root = str(Path("/scratch").resolve())
        self.source = str(Path("/source").resolve())
        self.prefix = [SHA, "echo GATE_PART_OK", self.common, self.source]
        self.paths = [str(Path(self.root, "thalamus-gatepart-" + name)) for name in gate.NAMES]

    def check(self):
        gate.preflight(SHA, self.root, self.source, self.repo)

    def replies(self):
        replies = list(self.prefix)
        for path in self.paths:
            replies += [path, self.common, "", "", "", "tracked.rs"]
        return replies

    def filesystem(self, replies):
        # All filesystem and Git queries are mocked: refusal tests cannot mutate a checkout.
        stack = ExitStack()
        stack.enter_context(patch.object(gate, "git", side_effect=replies))
        stack.enter_context(patch.object(gate.Path, "is_dir", return_value=True))
        stack.enter_context(patch.object(gate.Path, "exists", return_value=True))
        stack.enter_context(patch.object(gate.Path, "is_symlink", return_value=False))
        stack.enter_context(patch.object(gate.os.path, "lexists", return_value=True))
        return stack

    def test_clean_detached_worktrees_are_reusable(self):
        with self.filesystem(self.replies()):
            self.check()

    def test_missing_destinations_are_safe_without_creation(self):
        with self.filesystem(self.prefix), patch.object(gate.os.path, "lexists", return_value=False):
            self.check()

    def test_bad_sha_is_refused_before_git(self):
        for sha in ("HEAD", "a" * 39, "g" * 40, "a" * 41, "A" * 40):
            with self.subTest(sha=sha), patch.object(gate, "git") as git:
                with self.assertRaisesRegex(ValueError, "full lowercase 40-character"):
                    gate.preflight(sha, self.root, self.source, self.repo)
                git.assert_not_called()

    def test_tag_object_and_old_serial_only_commit_are_refused(self):
        for replies, reason in ((["0" * 40], "not a tag object"),
                                ([SHA, "echo LINUX_GATE_OK"], "part-aware")):
            with self.filesystem(replies), self.assertRaisesRegex(ValueError, reason):
                self.check()

    def test_newline_path_is_refused_before_git(self):
        with patch.object(gate, "git") as git, self.assertRaisesRegex(ValueError, "newlines"):
            gate.preflight(SHA, "bad\nroot", self.source, self.repo)
        git.assert_not_called()

    def test_invalid_sibling_is_refused(self):
        replies = self.prefix[:3] + [self.repo]
        with self.filesystem(replies), self.assertRaisesRegex(ValueError, "checkout root"):
            self.check()

    def test_symlink_or_non_directory_destination_is_refused(self):
        with self.filesystem(self.prefix), patch.object(gate.Path, "is_symlink", return_value=True):
            with self.assertRaisesRegex(ValueError, "not a reusable"):
                self.check()
        with self.filesystem(self.prefix), patch.object(
                gate.Path, "is_dir", side_effect=[True, True, False]):
            with self.assertRaisesRegex(ValueError, "not a reusable"):
                self.check()

    def test_nonroot_foreign_attached_dirty_and_untracked_destinations_are_refused(self):
        for tail, reason in (([self.repo], "not a git worktree root"),
                             ([self.paths[0], "/foreign/.git"], "different repository"),
                             ([self.paths[0], self.common, "main"], "must be detached"),
                             ([self.paths[0], self.common, "", " M tracked"], "tracked changes"),
                             ([self.paths[0], self.common, "", "", "tracked.rs", "tracked.rs"],
                              "untracked files would be overwritten")):
            with self.subTest(reason=reason), self.filesystem(self.prefix + tail):
                with self.assertRaisesRegex(ValueError, reason):
                    self.check()

    def test_dirty_last_destination_is_refused_before_any_mutation(self):
        replies = self.replies()
        replies[-3] = " M tracked"
        with self.filesystem(replies), patch.object(gate.subprocess, "run") as run:
            with self.assertRaisesRegex(ValueError, "tracked changes.*plugins"):
                self.check()
            run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
