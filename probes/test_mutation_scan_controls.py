"""Planted violations for scan guards, replayable as named mutation controls."""

import contextlib
import io
import unittest
from unittest.mock import patch

from probes import ckdev_test_names, ignored_unit_tests, latch_audit, no_external_path_deps


class ScanControls(unittest.TestCase):
    def test_latch_audit_reads_its_planted_unknown_slot(self):
        self.assertEqual(latch_audit.control_failures(), [], "planted latch controls misread")

    def test_external_path_probe_refuses_its_planted_sibling(self):
        self.assertTrue(
            no_external_path_deps.planted_violation_is_refused(),
            "planted external path dependency was not refused",
        )

    def test_ignored_unit_probe_refuses_a_planted_unlisted_test(self):
        planted = "thalamus-core tests::ordinary_test_parked_as_ignored"
        names = ignored_unit_tests.CORPUS_REPLAYS | {planted}
        output = io.StringIO()
        # Keep the real classifier and refusal path. Only Cargo's listing is a
        # fixture; the existing corpus replays remain present in both listings.
        with patch.object(ignored_unit_tests, "listed", return_value=names):
            with contextlib.redirect_stdout(output):
                code = ignored_unit_tests.main()
        self.assertEqual(code, 1, "planted ignored unit test was not refused")
        self.assertIn(f"RUNS NOWHERE  {planted}", output.getvalue())

    def test_ckdev_name_probe_refuses_production_named_test_binaries(self):
        self.assertTrue(
            ckdev_test_names.planted_controls_are_refused(),
            "planted production-named test binaries were not refused",
        )
