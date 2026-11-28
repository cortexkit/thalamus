"""Check the parity launcher's binary prerequisite without downloading Claude Code."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class ParityLauncherTests(unittest.TestCase):
    def test_rejects_a_supplied_binary_of_the_wrong_version(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "probes/claude-code-spike/run-parity-linux.sh"
            script.parent.mkdir(parents=True)
            shutil.copyfile(Path(__file__).with_name(script.name), script)

            # Fail locally if the launcher falls back to the current fetcher.
            fetcher = root / "probes/claude-code-linux/fetch.sh"
            fetcher.parent.mkdir()
            fetcher.write_text("#!/bin/sh\necho 'unexpected fetch' >&2\nexit 99\n")
            fetcher.chmod(0o755)

            binary = root / "fake claude"
            binary.write_text("#!/bin/sh\necho '2.1.332 (Claude Code)'\n")
            binary.chmod(0o755)
            result = subprocess.run(
                ["bash", script, root / "result.tar.xz"],
                env=dict(os.environ, CLAUDE_BIN=str(binary)),
                capture_output=True, text=True, timeout=10,
            )

        self.assertIn("CLAUDE_BIN must report 2.1.318 (Claude Code); got 2.1.332 (Claude Code)",
                      result.stderr)
        self.assertEqual(result.returncode, 2)
