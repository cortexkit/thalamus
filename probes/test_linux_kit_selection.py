#!/usr/bin/env python3
"""The filtered entry point preserves selections without running the whole kit."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class Selection(unittest.TestCase):
    def test_named_selection_delegates_without_positional_binary_arguments(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "linux-kit.sh"
            shutil.copyfile(Path(__file__).parent / "harness-llm-runner-conformance/linux-kit.sh", script)
            (root / "filtered-kit.sh").write_text('printf "selected=%s\\n" "$KIT_CASES"\n')
            environment = dict(os.environ, KIT_CASES="restart_survival_model_step,restart_survival_event_log")
            result = subprocess.run(["bash", str(script)], env=environment, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "selected=" + environment["KIT_CASES"] + "\n")

    def test_filtered_mode_never_silently_ignores_legacy_binary_arguments(self):
        script = Path(__file__).parent / "harness-llm-runner-conformance/linux-kit.sh"
        result = subprocess.run(["bash", str(script), "a-repository", "a-binary"],
                                env=dict(os.environ, KIT_CASES="restart_survival_model_step"),
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("accepts no positional arguments", result.stderr)


if __name__ == "__main__":
    unittest.main()
