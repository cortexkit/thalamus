"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from scripts.release import assets


BINARY = "ck-thalamus-harness"
VERSION = "0.1.0"
UNIX_TARGETS = ["darwin-arm64", "linux-x64", "linux-arm64"]
WINDOWS_TARGETS = ["windows-x64", "windows-arm64"]
WASM = "opencode2-plugin/thalamus/vendor/compaction-view/compaction_view.wasm"


class ReleaseAssets(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=assets.ROOT, text=True).strip()

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.built = self.root / "built"
        self.output = self.root / "output"

    def pack(self, target="linux-x64", *, reported=None, mode=0o755):
        name = BINARY + (".exe" if target.startswith("windows-") else "")
        binary = self.source / name
        if reported is None:
            reported = f"{BINARY} {VERSION} (commit {self.revision})"
        binary.write_text(f'''#!/usr/bin/env python3
from pathlib import Path
import sys
assert Path(sys.argv[0]).name == "ckdev-thalamus-harness"
assert sys.argv[1] == "--version"
assert Path(sys.argv[0]).with_name("opencode2-plugin").is_dir()
print({reported!r})
''')
        binary.chmod(mode)
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target, revision=self.revision))
        return self.built / f"{BINARY}-{target}.zip"

    def verify(self):
        assets.verify_target(argparse.Namespace(directory=self.built, target="linux-x64", revision=self.revision,
                                               version=VERSION))

    def sidecar(self, archive):
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        return f"{digest}  {archive.name}\n"

    def make_inventory(self, targets):
        for target in targets:
            archive = self.pack(target)
            archive.with_suffix(".zip.sha256").write_text(self.sidecar(archive))

    def assemble(self, *, publish_windows=False):
        assets.assemble(argparse.Namespace(directory=self.built, output=self.output, revision=self.revision,
                                           targets=assets.targets(publish_windows)))

    @unittest.skipUnless(sys.platform == "linux", "requires Linux ELF build tools")
    def test_glibc_floor_accepts_compatible_binaries_and_rejects_newer_versions(self):
        subprocess.run(["bash", "scripts/release/test-check-glibc.sh"], cwd=assets.ROOT, check=True)

    def test_archive_contains_host_code_with_loaders_and_wasm_in_place(self):
        with ZipFile(self.pack()) as archive:
            names = archive.namelist()
            self.assertIn(BINARY, names)
            self.assertIn("opencode2-plugin/thalamus/loader/index.ts", names)
            self.assertIn("pi-extension/thalamus/loader/index.ts", names)
            self.assertNotIn("pi-extension/loader/index.ts", names)
            self.assertIn("pi-extension/thalamus/vendor/compaction-view/compaction_view.wasm", names)
            self.assertIn("claude-code-plugin/thalamus/.claude-plugin/plugin.json", names)
            self.assertIn("claude-code-plugin/thalamus/hooks/thalamus.mjs", names)
            self.assertEqual(archive.read(WASM), subprocess.check_output(
                ["git", "show", f"{self.revision}:{WASM}"], cwd=assets.ROOT))
            self.assertTrue(all(not {"test", "tests", "node_modules"}.intersection(name.split("/")) for name in names))

    def test_checksums_follow_probing_the_extracted_binary_and_plugins(self):
        archive = self.pack()
        with patch.object(assets, "probe_host_files") as host_probe:
            self.verify()
        host_probe.assert_called_once()
        self.assertEqual(archive.with_suffix(".zip.sha256").read_text(), self.sidecar(archive))

    def test_failed_host_load_leaves_no_checksum(self):
        archive = self.pack()
        with patch.object(assets, "probe_host_files", side_effect=subprocess.CalledProcessError(1, "node")):
            with self.assertRaises(subprocess.CalledProcessError):
                self.verify()
        self.assertFalse(archive.with_suffix(".zip.sha256").exists())

    def test_rejects_dirty_or_mismatched_binary(self):
        for line in (f"{BINARY} {VERSION} (dirty)", f"{BINARY} {VERSION} (commit {'b' * 40})",
                     f"{BINARY} 9.9.9 (commit {self.revision})"):
            with self.subTest(line=line):
                archive = self.pack(reported=line)
                with self.assertRaisesRegex(ValueError, "unexpected --version"):
                    self.verify()
                self.assertFalse(archive.with_suffix(".zip.sha256").exists())
                archive.unlink()

    def test_rejects_nonexecutable_binary(self):
        with self.assertRaisesRegex(ValueError, "must be a nonempty executable"):
            self.pack(mode=0o644)

    def test_windows_is_withheld_and_manifest_retains_installer_format(self):
        self.assertEqual(assets.targets(False), UNIX_TARGETS)
        self.make_inventory(UNIX_TARGETS)
        with patch.dict(os.environ, {"THALAMUS_REQUIRES_CORE": ""}):
            self.assemble()
        self.assertEqual(json.loads((self.output / "release-manifest.json").read_text()),
                         {"binaries": {BINARY: {"reports": self.revision}}})
        self.assertEqual(sorted(path.name for path in self.output.glob("*.zip")),
                         sorted(f"{BINARY}-{target}.zip" for target in UNIX_TARGETS))

    def test_assembly_attaches_the_committed_module_page_with_its_checksum(self):
        self.make_inventory(UNIX_TARGETS)
        with patch.dict(os.environ, {"THALAMUS_REQUIRES_CORE": ""}):
            self.assemble()
        page = self.output / "module-thalamus-harness.md"
        self.assertEqual(page.read_bytes(), subprocess.check_output(
            ["git", "show", f"{self.revision}:docs/module/thalamus-harness.md"], cwd=assets.ROOT))
        self.assertEqual((self.output / "module-thalamus-harness.md.sha256").read_text(), self.sidecar(page))

    def test_windows_switch_requires_both_windows_archives(self):
        self.assertEqual(assets.targets(True), UNIX_TARGETS + WINDOWS_TARGETS)
        self.make_inventory(UNIX_TARGETS + WINDOWS_TARGETS[:1])
        with patch.dict(os.environ, {"THALAMUS_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, "missing .*windows-arm64.zip"):
                self.assemble(publish_windows=True)
            self.make_inventory(WINDOWS_TARGETS[1:])
            self.assemble(publish_windows=True)
        self.assertEqual(json.loads((self.output / "release-manifest.json").read_text()),
                         {"binaries": {BINARY: {"reports": self.revision}}, "requires_core": "1.2.3"})
        self.assertEqual(len(list(self.output.glob("*.zip"))), 5)
        for target in WINDOWS_TARGETS:
            with ZipFile(self.output / f"{BINARY}-{target}.zip") as archive:
                self.assertIn(f"{BINARY}.exe", archive.namelist())

    def test_assembly_refuses_an_unexpected_windows_asset_when_withheld(self):
        self.make_inventory(UNIX_TARGETS + WINDOWS_TARGETS)
        with self.assertRaisesRegex(ValueError, "unexpected .*windows-arm64.zip"):
            self.assemble()

    def test_assembly_refuses_corrupt_archive(self):
        self.make_inventory(UNIX_TARGETS)
        archive = self.built / f"{BINARY}-linux-x64.zip"
        archive.write_bytes(b"not the archived binary")
        with self.assertRaisesRegex(ValueError, "checksum does not match"):
            self.assemble()
        self.assertFalse(self.output.exists())

    def test_assembly_refuses_unexpected_zip_members_even_with_matching_checksum(self):
        self.make_inventory(UNIX_TARGETS)
        archive = self.built / f"{BINARY}-linux-x64.zip"
        with ZipFile(archive, "a") as zipped:
            zipped.writestr("../unrelated", b"content")
        archive.with_suffix(".zip.sha256").write_text(self.sidecar(archive))
        with self.assertRaisesRegex(ValueError, "wrong ZIP members: .*unexpected.*unrelated"):
            self.assemble()
