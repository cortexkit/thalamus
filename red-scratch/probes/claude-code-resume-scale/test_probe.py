import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import probe


class OutputPrivacy(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name) / "run"
        prior = os.umask(0o022)
        self.addCleanup(os.umask, prior)

    def capture(self):
        args = ["probe.py", "--claude", "/unused", "--out", str(self.root), "capture"]
        with patch.object(sys, "argv", args), patch.object(probe, "capture") as capture:
            capture.side_effect = lambda _, root, __: probe.write_rows(root / "rows.jsonl", [{"synthetic": True}])
            probe.main()
            capture.assert_called_once()

    def test_creates_owner_only_output(self):
        self.capture()
        self.assertEqual(stat.S_IMODE(self.root.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE((self.root / "rows.jsonl").stat().st_mode), 0o600)

    def test_refuses_public_existing_output_root(self):
        self.root.mkdir(mode=0o755)
        with self.assertRaises(PermissionError):
            self.capture()
        self.assertFalse((self.root / "rows.jsonl").exists())


if __name__ == "__main__":
    unittest.main()
