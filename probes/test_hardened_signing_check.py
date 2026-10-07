"""Tests for the parsing that decides whether a binary is hardened.

These run on any platform: they feed the parsers the text `codesign` prints, so CI on Linux
covers the decision logic even though `codesign` itself exists only on macOS. The samples are
copied from real `codesign` output on this project's binaries.
"""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import hardened_signing_check as h  # noqa: E402 (the path setup above must run first)

# `codesign -dv --verbose=2` output. UNHARDENED is the placed gateway as it is today; HARDENED
# is a copy of it re-signed with `-o runtime`.
UNHARDENED = """Executable=/Users/someone/.local/share/cortexkit/bin/ck-thalamus
Identifier=ck-thalamus
Format=Mach-O thin (arm64)
CodeDirectory v=20400 size=25252 flags=0x2(adhoc) hashes=784+2 location=embedded
Signature=adhoc
"""
HARDENED = UNHARDENED.replace(
    "CodeDirectory v=20400 size=25252 flags=0x2(adhoc)",
    "CodeDirectory v=20500 size=25260 flags=0x10002(adhoc,runtime)",
)
# A Developer ID binary with no flags set prints the bare hex value.
NO_FLAGS = UNHARDENED.replace("flags=0x2(adhoc)", "flags=0x0")

ENTITLEMENTS_WITH_DEBUG = b"""<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>com.apple.security.get-task-allow</key><true/>
</dict></plist>
"""
ENTITLEMENTS_JIT_ONLY = b"""<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>com.apple.security.cs.allow-jit</key><true/>
</dict></plist>
"""


class FlagParsing(unittest.TestCase):
    def test_hardened_binary_reports_runtime(self):
        self.assertEqual(h.code_directory_flags(HARDENED), {"adhoc", "runtime"})

    def test_unhardened_binary_lacks_runtime(self):
        flags = h.code_directory_flags(UNHARDENED)
        self.assertEqual(flags, {"adhoc"})
        self.assertNotIn("runtime", flags)

    def test_bare_hex_flags_mean_no_named_flags(self):
        self.assertEqual(h.code_directory_flags(NO_FLAGS), set())

    def test_missing_flags_line_cannot_be_measured(self):
        # An unreadable report must not read as "no runtime" or as "runtime present".
        with self.assertRaises(h.CannotMeasure):
            h.code_directory_flags("Executable=/x\nSignature=adhoc\n")


class EntitlementParsing(unittest.TestCase):
    def test_no_entitlements_grant_nothing(self):
        self.assertFalse(h.grants_get_task_allow(b""))

    def test_get_task_allow_is_detected(self):
        self.assertTrue(h.grants_get_task_allow(ENTITLEMENTS_WITH_DEBUG))

    def test_other_entitlements_do_not_count(self):
        # JIT entitlements keep the attach refusal (measured by Prefrontal), so they are allowed.
        self.assertFalse(h.grants_get_task_allow(ENTITLEMENTS_JIT_ONLY))

    def test_garbled_entitlements_cannot_be_measured(self):
        with self.assertRaises(h.CannotMeasure):
            h.grants_get_task_allow(b"<plist><dict><key>unterminated")


class Smoke(unittest.TestCase):
    def setUp(self):
        scratch = Path(tempfile.gettempdir()) / "thalamus-tests"
        scratch.mkdir(parents=True, exist_ok=True)
        self.directory = tempfile.TemporaryDirectory(prefix="signing-test-", dir=scratch)
        self.addCleanup(self.directory.cleanup)
        self.binary = Path(self.directory.name) / "ck-thalamus.staged-sha"
        self.binary.write_bytes(b"staged binary")

    def test_smoke_runs_ckdev_named_hard_link_and_checks_the_staged_signature(self):
        smoke_paths = []
        signature_paths = []

        def run(cmd):
            if cmd[0] == "codesign":
                signature_paths.append(cmd[-1])
                return subprocess.CompletedProcess(cmd, 0, b"", HARDENED.encode())
            executable = Path(cmd[0])
            smoke_paths.append(executable)
            self.assertEqual(executable.name, "ckdev-thalamus")
            self.assertEqual(cmd[1:], ["--help"])
            self.assertTrue(os.path.samefile(executable, self.binary))
            return subprocess.CompletedProcess(cmd, 0, b"", b"")

        with patch.object(h, "run", side_effect=run):
            self.assertEqual(h.check(str(self.binary), smoke=True), [])
        self.assertEqual(signature_paths, [str(self.binary)] * 3)
        self.assertEqual(len(smoke_paths), 1)
        self.assertFalse(smoke_paths[0].parent.exists())
        self.assertEqual(self.binary.read_bytes(), b"staged binary")

    def test_smoke_cleans_up_when_execution_cannot_be_measured(self):
        smoke_paths = []

        def run(cmd):
            smoke_paths.append(Path(cmd[0]))
            raise h.CannotMeasure("execution timed out")

        with patch.object(h, "run", side_effect=run):
            with self.assertRaisesRegex(h.CannotMeasure, "execution timed out"):
                h.smoke_binary(str(self.binary))
        self.assertFalse(smoke_paths[0].parent.exists())

    def test_link_failure_refuses_smoke_without_running_a_resigned_copy(self):
        with patch.object(h.os, "link", side_effect=OSError("different volume")), \
                patch.object(h, "run") as run:
            with self.assertRaisesRegex(h.CannotMeasure, "different volume"):
                h.smoke_binary(str(self.binary))
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
