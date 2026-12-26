"""Repository scans must refuse the violations they claim to detect."""

import contextlib
import io
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from probes import (
    ckdev_test_names,
    ignored_unit_tests,
    no_duplicate_subc,
    no_external_path_deps,
    path_lengths,
)


class ScanControls(unittest.TestCase):
    def test_path_length_probe_refuses_overlong_tracked_paths(self):
        at_limit = f"fixtures/{'a' * 147}.bin"
        too_long = f"fixtures/{'b' * 148}.bin"
        too_long_on_windows = f"fixtures/{'c' * 146}\U0001f9ea.bin"
        with tempfile.TemporaryDirectory(prefix="path-length-control-") as scratch:
            root = Path(scratch)
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            (root / "fixtures").mkdir()
            for path in (at_limit, too_long, too_long_on_windows):
                (root / path).touch()
            subprocess.run(["git", "add", "--", at_limit], cwd=root, check=True)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(path_lengths.main(root), 0)
            self.assertIn("checked 1 tracked paths", output.getvalue())

            subprocess.run(
                ["git", "add", "--", too_long, too_long_on_windows], cwd=root, check=True
            )
            errors = io.StringIO()
            with contextlib.redirect_stderr(errors):
                self.assertEqual(path_lengths.main(root), 1)
            for path in (too_long, too_long_on_windows):
                self.assertIn(f"{path!r}: 161 characters; maximum is 160", errors.getvalue())
            self.assertIn("2 violation(s) in 3 tracked paths", errors.getvalue())

    def test_subc_probe_refuses_probe_version_different_from_root(self):
        with tempfile.TemporaryDirectory(prefix="subc-lock-control-") as scratch:
            root = Path(scratch)
            (root / "Cargo.lock").write_text(
                '[[package]]\nname="subc-protocol"\nversion="0.36.3"\n'
            )
            probe = root / "probes" / "planted"
            probe.mkdir(parents=True)
            (probe / "Cargo.lock").write_text(
                '[[package]]\nname="subc-protocol"\nversion="0.34.5"\n'
            )
            output = io.StringIO()
            with patch.object(no_duplicate_subc, "ROOT", root):
                with contextlib.redirect_stdout(output):
                    self.assertEqual(no_duplicate_subc.main(), 1, output.getvalue())
            self.assertIn(
                "probes/planted/Cargo.lock: refused: subc-protocol resolves to 0.34.5; "
                "root Cargo.lock resolves to 0.36.3",
                output.getvalue(),
            )

    def test_subc_probe_refuses_duplicate_in_standalone_probe_lock(self):
        with tempfile.TemporaryDirectory(prefix="subc-lock-control-") as scratch:
            root = Path(scratch)
            good = '[[package]]\nname="subc-os"\nversion="0.1.30"\n'
            (root / "Cargo.lock").write_text(good)
            probe = root / "probes" / "planted"
            probe.mkdir(parents=True)
            (probe / "Cargo.lock").write_text(
                good + '[[package]]\nname="subc-os"\nversion="0.2.0"\n'
            )
            output = io.StringIO()
            with patch.object(no_duplicate_subc, "ROOT", root):
                with contextlib.redirect_stdout(output):
                    self.assertEqual(no_duplicate_subc.main(), 1)
            self.assertIn("Cargo.lock: all 1 subc packages", output.getvalue())
            self.assertIn("probes/planted/Cargo.lock: refused: subc-os", output.getvalue())

    def test_subc_probe_refuses_planted_duplicate_versions(self):
        planted = {"package": [
            {"name": "subc-os", "version": "0.1.30"},
            {"name": "subc-os", "version": "0.2.0"},
            {"name": "subc-protocol", "version": "0.34.5"},
            {"name": "subc-protocol", "version": "0.36.3"},
        ]}
        output = io.StringIO()
        with patch.object(no_duplicate_subc.tomllib, "load", return_value=planted):
            with contextlib.redirect_stdout(output):
                code = no_duplicate_subc.main()
        self.assertEqual(code, 1)
        self.assertIn("subc-os has multiple versions: 0.1.30, 0.2.0", output.getvalue())
        self.assertIn("subc-protocol has multiple versions: 0.34.5, 0.36.3", output.getvalue())

    def test_subc_probe_accepts_one_version_and_ignores_other_packages(self):
        lock = {"package": [
            {"name": "subc-os", "version": "0.1.30"},
            {"name": "unrelated", "version": "1.0.0"},
            {"name": "unrelated", "version": "2.0.0"},
        ]}
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(no_duplicate_subc.check(lock), 0)
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(no_duplicate_subc.check({"package": []}), 2)

    def test_external_path_probe_refuses_its_planted_sibling(self):
        self.assertTrue(
            no_external_path_deps.planted_violation_is_refused(),
            "planted external path dependency was not refused",
        )

    def test_ignored_unit_probe_refuses_a_planted_unlisted_test(self):
        planted = "thalamus-core tests::ordinary_test_parked_as_ignored"
        code, output = self.ignored_unit_probe(default=lambda names: names | {planted})
        self.assertEqual(code, 1, "planted ignored unit test was not refused")
        self.assertIn(f"RUNS NOWHERE  {planted}", output)

    def ignored_unit_probe(self, default=set, feature=set):
        """Run the probe over a clean workspace whose listings `default` and `feature` edit.

        Only cargo's output is a fixture. What is listed, and how the listings are compared
        with the register, is the probe's own.
        """
        live = {
            name for name in ignored_unit_tests.REGISTERED
            if name.startswith(ignored_unit_tests.CONFORMANCE_LIVE)
        }
        workspace = ignored_unit_tests.REGISTERED - live

        def cargo(command, **_):
            if "--manifest-path" in command:
                names = live
            elif "thalamus-harness-module/test-support" in command:
                names = feature(workspace | ignored_unit_tests.TEST_SUPPORT_ONLY)
            else:
                names = default(workspace)
            listing = "\n".join(sorted(names))
            return subprocess.CompletedProcess(command, 0, stdout=listing, stderr="")

        output = io.StringIO()
        with patch.object(ignored_unit_tests.subprocess, "run", side_effect=cargo):
            with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
                code = ignored_unit_tests.main()
        return code, output.getvalue()

    def test_ignored_unit_probe_accepts_the_registered_tests_of_both_builds(self):
        code, output = self.ignored_unit_probe()
        self.assertEqual(code, 0, output)
        self.assertEqual(output.count("all registered"), 2, output)

    def test_ignored_unit_probe_refuses_a_removed_feature_only_test(self):
        removed = max(ignored_unit_tests.TEST_SUPPORT_ONLY)
        code, output = self.ignored_unit_probe(feature=lambda names: names - {removed})
        self.assertEqual(code, 1, "a removed feature-only test was not missed")
        self.assertIn(f"VANISHED  {removed}", output)

    def test_ignored_unit_probe_refuses_an_unregistered_feature_only_test(self):
        planted = "thalamus-harness-module tests::feature_only_test_parked_as_ignored"
        code, output = self.ignored_unit_probe(feature=lambda names: names | {planted})
        self.assertEqual(code, 1, "planted feature-only ignored test was not refused")
        self.assertIn(f"RUNS NOWHERE  {planted}", output)

    def test_ignored_unit_probe_refuses_a_test_gone_from_the_default_build_only(self):
        removed = max(ignored_unit_tests.REGISTERED)
        code, output = self.ignored_unit_probe(default=lambda names: names - {removed})
        self.assertEqual(code, 1, "a test missing without the feature was not missed")
        self.assertIn(f"VANISHED  {removed}", output)

    def test_ignored_unit_probe_exits_two_when_one_build_lists_nothing(self):
        code, output = self.ignored_unit_probe(feature=lambda names: set())
        self.assertEqual(code, 2, output)
        self.assertIn("tests found at all", output)

    def test_ckdev_name_probe_distinguishes_daemons_from_holder_self_spawns(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertTrue(
                ckdev_test_names.planted_controls_are_refused(),
                "planted daemon paths or the holder self-spawn were misclassified",
            )
        for name, result in (
            ("src/holder_self_spawn", "allowed"),
            ("src/daemon_config", "refused"),
            ("src/daemon_call", "refused"),
            ("tests/holder_daemon", "refused"),
            ("src/holder_cargo", "refused"),
        ):
            self.assertIn(f"control: crates/sample/{name}.rs: {result}", output.getvalue())

    def test_ckdev_name_probe_exits_two_if_a_holder_control_is_not_refused(self):
        original = ckdev_test_names.holder_self_spawn_fields

        def excuse_cargo_field(tokens, source_path):
            if source_path.name == "holder_cargo.rs":
                return {i for i, (value, _) in enumerate(tokens) if value == "program"}
            return original(tokens, source_path)

        with patch.object(ckdev_test_names, "holder_self_spawn_fields", excuse_cargo_field):
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(ckdev_test_names.main(), 2)
