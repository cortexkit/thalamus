"""Tests for the parsing that decides whether a binary is hardened.

These run on any platform: they feed the parsers the text `codesign` prints, so CI on Linux
covers the decision logic even though `codesign` itself exists only on macOS. The samples are
copied from real `codesign` output on this project's binaries.
"""
import os
import sys
import unittest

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


if __name__ == "__main__":
    unittest.main()
