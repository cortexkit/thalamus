"""Repository scans must refuse the violations they claim to detect."""

import contextlib
import io
import unittest
from unittest.mock import patch

from probes import ckdev_test_names, ignored_unit_tests, no_external_path_deps


class ScanControls(unittest.TestCase):
    def test_external_path_probe_refuses_its_planted_sibling(self):
        self.assertTrue(
            no_external_path_deps.planted_violation_is_refused(),
            "planted external path dependency was not refused",
        )

    def test_ignored_unit_probe_refuses_a_planted_unlisted_test(self):
        planted = "thalamus-core tests::ordinary_test_parked_as_ignored"
        names = ignored_unit_tests.REGISTERED | {planted}
        output = io.StringIO()
        # Keep the real classifier and refusal path. Only Cargo's listing is a
        # fixture; every registered ignored test remains present in both listings.
        with patch.object(ignored_unit_tests, "listed", return_value=names):
            with contextlib.redirect_stdout(output):
                code = ignored_unit_tests.main()
        self.assertEqual(code, 1, "planted ignored unit test was not refused")
        self.assertIn(f"RUNS NOWHERE  {planted}", output.getvalue())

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
