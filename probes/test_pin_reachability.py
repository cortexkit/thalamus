#!/usr/bin/env python3
"""Tests for the test-daemon version rule in pin_reachability.py.

The rule is that the daemon the real-daemon tests run against must be at least as
new as every subc crate this workspace links, because production runs this
module's older-protocol crates against a newer daemon. The tests pin down both
directions: a daemon that is new enough passes, and one that is older than, or
lacks, a linked crate fails.
"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pin_reachability as probe  # noqa: E402

REV = "481b9d4a8189ae42f4c691fb29bd9d3b464955eb"


class DaemonVersionRule(unittest.TestCase):
    def test_crate_newer_than_daemon_fails(self) -> None:
        failures = probe.daemon_version_failures(
            {"subc-protocol": "0.32.0"}, {"subc-protocol": "0.31.9"}, REV
        )
        self.assertEqual(len(failures), 1)
        self.assertIn("subc-protocol 0.32.0", failures[0])
        self.assertIn("older", failures[0])

    def test_equal_versions_pass(self) -> None:
        self.assertEqual(
            probe.daemon_version_failures(
                {"subc-protocol": "0.31.0"}, {"subc-protocol": "0.31.0"}, REV
            ),
            [],
        )

    def test_daemon_newer_than_crate_passes(self) -> None:
        self.assertEqual(
            probe.daemon_version_failures(
                {"subc-protocol": "0.31.0", "subc-transport": "0.12.0"},
                {"subc-protocol": "0.32.6", "subc-transport": "0.13.0"},
                REV,
            ),
            [],
        )

    def test_crate_missing_from_daemon_tree_fails(self) -> None:
        failures = probe.daemon_version_failures(
            {"subc-protocol": "0.31.0", "subc-gone": "0.1.0"},
            {"subc-protocol": "0.31.0", "subc-gone": None},
            REV,
        )
        self.assertEqual(len(failures), 1)
        self.assertIn("subc-gone", failures[0])
        self.assertIn("has no crates/subc-gone", failures[0])

    def test_components_compare_numerically_not_as_text(self) -> None:
        # As text "0.9.0" sorts above "0.10.0", which would let a daemon built from
        # 0.9.0 pass against a linked 0.10.0.
        failures = probe.daemon_version_failures(
            {"subc-protocol": "0.10.0"}, {"subc-protocol": "0.9.0"}, REV
        )
        self.assertEqual(len(failures), 1)
        self.assertEqual(
            probe.daemon_version_failures(
                {"subc-protocol": "0.9.0"}, {"subc-protocol": "0.10.0"}, REV
            ),
            [],
        )

    def test_unorderable_version_fails(self) -> None:
        failures = probe.daemon_version_failures(
            {"subc-protocol": "0.31.0"}, {"subc-protocol": "0.32.0-alpha.1"}, REV
        )
        self.assertEqual(len(failures), 1)
        self.assertIn("cannot order", failures[0])


if __name__ == "__main__":
    unittest.main()
