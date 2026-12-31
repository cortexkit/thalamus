"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from struct import pack_into
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile, ZipInfo

from scripts.release import assets, check_windows_pe


BINARY = "ck-thalamus-harness"
VERSION = "0.1.0"
MACOS = "darwin-arm64"
INTEL_MACOS = "darwin-x64"
APP = "Agent Foundational Toolkit.app"
APP_BINARY = f"{APP}/Contents/MacOS/{BINARY}"
APP_NOTICES = f"{APP}/Contents/Resources/THIRD-PARTY-NOTICES.md"
UNIX_TARGETS = [MACOS, INTEL_MACOS, "linux-x64", "linux-arm64"]
WINDOWS_TARGETS = ["windows-x64", "windows-arm64"]
WASM = "opencode2-plugin/thalamus/vendor/compaction-view/compaction_view.wasm"
PE_OPTIONAL = 0x98
PE_DIRECTORIES = PE_OPTIONAL + 112
PE_NORMAL = 0x200
PE_DELAY = 0x300


def pe_image(target, *, normal=(), delay=(), legacy_delay=False):
    # One file-backed section, with the directory RVAs distinct from file offsets.
    machine = {"windows-x64": 0x8664, "windows-arm64": 0xAA64}[target]
    data = bytearray(0x600)
    data[:2] = b"MZ"
    pack_into("<I", data, 0x3C, 0x80)
    pack_into("<4sHHIIIHH", data, 0x80, b"PE\0\0", machine, 1, 0, 0, 0, 240, 2)
    pack_into("<H", data, PE_OPTIONAL, 0x20B)
    base = 0x400000
    pack_into("<Q", data, PE_OPTIONAL + 24, base)
    pack_into("<II", data, PE_OPTIONAL + 56, 0x2000, 0x200)
    pack_into("<I", data, PE_OPTIONAL + 108, 16)
    pack_into("<8sIIII", data, PE_OPTIONAL + 240, b".rdata", 0x400, 0x1000, 0x400, 0x200)

    def rva(offset):
        return 0x1000 + offset - 0x200

    name_offset = 0x400
    for index, names, table, width in ((1, normal, PE_NORMAL, 20), (13, delay, PE_DELAY, 32)):
        if names:
            pack_into("<II", data, PE_DIRECTORIES + 8 * index, rva(table), width * (len(names) + 1))
        for i, name in enumerate(names):
            descriptor = table + width * i
            if index == 1:
                pack_into("<5I", data, descriptor, rva(0x580), 0, 0, rva(name_offset), rva(0x590))
            else:
                adjust = base if legacy_delay else 0
                pack_into("<8I", data, descriptor, int(not legacy_delay), rva(name_offset) + adjust,
                          rva(0x5A0) + adjust, rva(0x590) + adjust, rva(0x580) + adjust, 0, 0, 0)
            encoded = name.encode("ascii") + b"\0"
            data[name_offset:name_offset + len(encoded)] = encoded
            name_offset += len(encoded)
    return data


class WindowsImports(unittest.TestCase):
    def test_reads_both_import_tables_and_allows_windows_ucrt(self):
        for target in WINDOWS_TARGETS:
            with self.subTest(target=target):
                data = pe_image(target, normal=("KERNEL32.dll", "UcRtBaSe.DlL"),
                                delay=("api-ms-win-crt-runtime-l1-1-0.dll",))
                data[0x50:0x52] = b"MZ"  # An isolated signature is not another image.
                self.assertEqual(check_windows_pe.inspect_image(data, target, "test.exe"), [
                    ("normal", "KERNEL32.dll"), ("normal", "UcRtBaSe.DlL"),
                    ("delay-load", "api-ms-win-crt-runtime-l1-1-0.dll"),
                ])

    def test_refuses_runtime_families_in_each_table_on_each_target(self):
        for target in WINDOWS_TARGETS:
            for kind in ("normal", "delay-load"):
                for dll in ("VcRuntime140_1.dll", "MSVCP140_ATOMIC_WAIT.DLL", "CONCRT140.dll",
                            "MSVCR120.dll", "MSVCRT.dll", "VCOMP140.dll", "vccorlib140.dll",
                            "MFC140U.dll", "ucrtbased.dll", r"redist\VCRUNTIME140.dll."):
                    with self.subTest(target=target, kind=kind, dll=dll):
                        names = ("KERNEL32.dll", dll)
                        data = pe_image(target, normal=names) if kind == "normal" else pe_image(target, delay=names)
                        with self.assertRaisesRegex(ValueError, rf"{kind} imports: .*MSVC runtime DLL"):
                            check_windows_pe.inspect_image(data, target, "test.exe")

    def test_checks_legacy_delay_va_name(self):
        data = pe_image("windows-x64", delay=("VCRUNTIME140.dll",), legacy_delay=True)
        with self.assertRaisesRegex(ValueError, "delay-load imports: .*VCRUNTIME140.dll"):
            check_windows_pe.inspect_image(data, "windows-x64", "test.exe")

    def test_refuses_malformed_headers_directories_descriptors_and_names(self):
        target = "windows-arm64"
        data = pe_image(target, normal=("KERNEL32.dll",), delay=("KERNEL32.dll",))
        for offset, fmt, value, message in (
            (PE_OPTIONAL, "<H", 0x10B, r"expected a PE32\+"),
            (PE_OPTIONAL + 108, "<I", 17, "truncated PE data directories"),
            (PE_DIRECTORIES + 8, "<I", 0, "normal imports: RVA"),
            (PE_DIRECTORIES + 8 * 13 + 4, "<I", 32, "delay-load imports: .*no null descriptor"),
            (PE_NORMAL + 12, "<I", 0x2000, "normal imports: RVA"),
            (PE_DELAY, "<I", 2, "delay-load imports: invalid delay-load attributes"),
            (PE_DELAY + 4, "<I", 0x13FF, "delay-load imports: invalid DLL name"),
        ):
            with self.subTest(offset=offset, value=value):
                malformed = data.copy()
                malformed[-1] = ord("X")  # The last byte cannot start a terminated name.
                pack_into(fmt, malformed, offset, value)
                with self.assertRaisesRegex(ValueError, message):
                    check_windows_pe.inspect_image(malformed, target, "test.exe")
        for size in (0, 2, 0x80, 0x99, len(data) - 1):
            with self.subTest(size=size), self.assertRaisesRegex(ValueError, "missing or truncated|truncated"):
                check_windows_pe.inspect_image(data[:size], target, "test.exe")

    def test_refuses_wrong_machine_and_embedded_pe(self):
        data = pe_image("windows-x64")
        with self.assertRaisesRegex(ValueError, "does not match windows-arm64"):
            check_windows_pe.inspect_image(data, "windows-arm64", "test.exe")
        with self.assertRaisesRegex(ValueError, "embedded PE at file offset 0x600"):
            check_windows_pe.inspect_image(data + data, "windows-x64", "test.exe")


class ReleaseAssets(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=assets.ROOT, text=True).strip()
        cls.stores = json.loads(assets.git_bytes("show", f"{cls.revision}:{assets.STORES}"))
        cls.formats = json.loads(assets.git_bytes("show", f"{cls.revision}:{assets.FORMATS}"))
        cls.restore = json.loads(assets.git_bytes("show", f"{cls.revision}:{assets.RESTORE}"))

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.built = self.root / "built"
        self.output = self.root / "output"

    def pack(self, target="linux-x64", *, reported=None, mode=0o755, image=None, notices="License texts\n"):
        binary = self.source / assets.member_name(target)
        if target in WINDOWS_TARGETS:
            binary.write_bytes(pe_image(target, normal=("ucrtbase.dll",)) if image is None else image)
        else:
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
        listed = self.root / "notices.md"
        listed.write_text(notices)
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target, revision=self.revision,
                                       notices=listed))
        return self.built / f"{BINARY}-{target}.zip"

    def app_zip(self, defect=None, *, target=MACOS):
        version = f"{BINARY} {VERSION} (commit {self.revision})"
        if defect == "wrong commit":
            version = f"{BINARY} {VERSION} (commit {'b' * 40})"
        program = f'''#!/usr/bin/env python3
from pathlib import Path
import sys
path = Path(sys.argv[0])
assert path.name == {BINARY!r}
assert path.parent.parent.parent.name == {APP!r}
assert path.parent.parent.joinpath("Resources", "THIRD-PARTY-NOTICES.md").is_file()
assert sys.argv[1:] == ["--version"]
print({version!r})
'''
        executable = stat.S_IFREG | (0o644 if defect == "not executable" else 0o755)
        notices = " \n" if defect == "empty notices" else "License texts\n"
        regular = stat.S_IFREG | 0o644
        entries = [
            (f"{APP}/", "", stat.S_IFDIR | 0o755),
            (APP_BINARY, program, executable),
            (f"{APP}/Contents/Info.plist", "plist", regular),
            (f"{APP}/Contents/Resources/CortexKit.icns", "icon", regular),
            (f"{APP}/Contents/_CodeSignature/CodeResources", "signature", regular),
            (f"{APP}/Contents/CodeResources", "ticket", regular),
        ]
        if defect != "missing notices":
            mode = stat.S_IFLNK | 0o777 if defect == "linked notices" else regular
            entries.append((APP_NOTICES, notices, mode))
        if defect == "file beside app":
            entries.append(("extra.txt", "unexpected", regular))
        if defect == "bare program":
            entries = [(BINARY, program, executable)]
        if defect == "wrong app":
            entries = [(name.replace(APP, "Wrong.app"), data, mode) for name, data, mode in entries]
        self.built.mkdir(exist_ok=True)
        archive = self.built / f"{BINARY}-{target}.zip"
        with ZipFile(archive, "w") as zipped:
            for name, data, mode in entries:
                entry = ZipInfo(name)
                entry.create_system = 3
                entry.external_attr = mode << 16
                zipped.writestr(entry, data)
        return archive

    def verify(self, target="linux-x64"):
        assets.verify_target(argparse.Namespace(directory=self.built, target=target, revision=self.revision,
                                               version=VERSION))

    def sidecar(self, archive):
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        return f"{digest}  {archive.name}\n"

    def make_inventory(self, targets):
        for target in targets:
            archive = self.app_zip(target=target) if target in (MACOS, INTEL_MACOS) else self.pack(target)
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
            self.assertIn("pi-extension/thalamus/package-lock.json", names)
            self.assertNotIn("pi-extension/thalamus/bun.lock", names)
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

    def test_macos_zip_runs_the_program_from_its_app(self):
        for target in (MACOS, INTEL_MACOS):
            with self.subTest(target=target):
                archive = self.app_zip(target=target)
                sidecar = archive.with_suffix(".zip.sha256")
                sidecar.write_text(self.sidecar(archive))
                with patch.object(assets, "probe_host_files") as host_probe:
                    self.verify(target)
                host_probe.assert_not_called()
                self.assertEqual(sidecar.read_text(), self.sidecar(archive))

    def test_macos_targets_use_the_shared_packager(self):
        for target in (MACOS, INTEL_MACOS):
            with self.subTest(target=target):
                with self.assertRaisesRegex(ValueError, "built by the macos-module-app action"):
                    self.pack(target)

    def test_macos_verification_refuses_wrong_revision_or_checksum(self):
        archive = self.app_zip("wrong commit")
        sidecar = archive.with_suffix(".zip.sha256")
        with self.assertRaisesRegex(ValueError, "unexpected --version"):
            self.verify(MACOS)
        self.assertFalse(sidecar.exists())
        self.app_zip()
        sidecar.write_text("wrong checksum\n")
        with self.assertRaisesRegex(ValueError, "checksum does not match the ZIP"):
            self.verify(MACOS)
        self.assertEqual(sidecar.read_text(), "wrong checksum\n")

    def test_macos_verification_and_assembly_refuse_wrong_app_layout(self):
        for defect, message in (
            ("bare program", r"only Agent Foundational Toolkit\.app; found .*ck-thalamus-harness"),
            ("file beside app", r"only Agent Foundational Toolkit\.app; found .*extra\.txt"),
            ("wrong app", r"only Agent Foundational Toolkit\.app; found .*Wrong\.app"),
            ("missing notices", r"missing .*Resources/THIRD-PARTY-NOTICES\.md"),
            ("empty notices", r"Resources/THIRD-PARTY-NOTICES\.md must be nonempty"),
            ("linked notices", r"Resources/THIRD-PARTY-NOTICES\.md must be a regular file"),
            ("not executable", r"MacOS/ck-thalamus-harness must be executable"),
        ):
            with self.subTest(defect=defect):
                archive = self.app_zip(defect)
                sidecar = archive.with_suffix(".zip.sha256")
                sidecar.write_text(self.sidecar(archive))
                with self.assertRaisesRegex(ValueError, message):
                    self.verify(MACOS)
                with self.assertRaisesRegex(ValueError, message):
                    assets.assemble(argparse.Namespace(directory=self.built, output=self.output,
                                                        revision=self.revision, targets=[MACOS]))
                self.assertFalse(self.output.exists())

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

    def test_archive_carries_the_third_party_notices_and_refuses_empty_ones(self):
        with ZipFile(self.pack(notices="MIT, for example\n")) as archive:
            self.assertEqual(archive.read("THIRD-PARTY-NOTICES.md"), b"MIT, for example\n")
        with self.assertRaisesRegex(ValueError, "THIRD-PARTY-NOTICES.md must be nonempty"):
            self.pack("linux-arm64", notices="")

    def test_every_crate_names_its_license(self):
        """The notices step refuses a crate without one, but only late in a package build."""
        root = Path(__file__).resolve().parents[2]
        manifests = sorted(root.glob("crates/*/Cargo.toml"))
        self.assertTrue(manifests)
        unnamed = [str(path.relative_to(root)) for path in manifests
                   if not re.search(r"^license(\.workspace)?\s*=", path.read_text(), re.M)]
        self.assertEqual(unnamed, [])

    def test_matrix_names_the_rust_target_of_every_archive(self):
        self.assertEqual(assets.TRIPLES.keys(), assets.RUNNERS.keys())

    def test_intel_macos_is_built_on_apple_silicon_and_tested_on_intel(self):
        for publish_windows in (False, True):
            with self.subTest(publish_windows=publish_windows):
                matrix = json.loads(subprocess.check_output([
                    sys.executable, "scripts/release/assets.py", "matrix", str(publish_windows).lower(),
                ], cwd=assets.ROOT))
                self.assertIn({"target": "darwin-x64", "runner": "macos-15-intel", "builder": "macos-latest",
                               "triple": "x86_64-apple-darwin"}, matrix["include"])
                others = [row for row in matrix["include"] if row["target"] != "darwin-x64"]
                self.assertTrue(all(row["builder"] == row["runner"] for row in others))
                self.assertEqual(matrix["target"], [row["target"] for row in matrix["include"]])

    def test_assembly_waits_for_the_intel_macos_zip_and_sidecar(self):
        self.make_inventory([MACOS, "linux-x64", "linux-arm64"])
        with self.assertRaisesRegex(ValueError, r"missing .*darwin-x64\.zip.*darwin-x64\.zip\.sha256"):
            self.assemble()
        self.assertFalse(self.output.exists())
        self.app_zip(target=INTEL_MACOS)
        with self.assertRaisesRegex(ValueError, r"missing .*darwin-x64\.zip\.sha256"):
            self.assemble()
        self.assertFalse(self.output.exists())

    def test_windows_is_withheld_and_manifest_retains_installer_format(self):
        self.assertEqual(assets.targets(False), UNIX_TARGETS)
        self.make_inventory(UNIX_TARGETS)
        with patch.dict(os.environ, {"THALAMUS_REQUIRES_CORE": ""}):
            self.assemble()
        self.assertEqual(json.loads((self.output / "release-manifest.json").read_text()),
                         {"binaries": {BINARY: {"reports": self.revision}}, "stores": self.stores,
                          "formats": self.formats, "restore": self.restore})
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
                         {"binaries": {BINARY: {"reports": self.revision}}, "requires_core": "1.2.3",
                          "stores": self.stores, "formats": self.formats, "restore": self.restore})
        self.assertEqual(len(list(self.output.glob("*.zip"))), 6)
        for target in WINDOWS_TARGETS:
            with ZipFile(self.output / f"{BINARY}-{target}.zip") as archive:
                self.assertIn(f"{BINARY}.exe", archive.namelist())

    def append_host_member(self, archive, name, data):
        entry = ZipInfo(name)
        entry.create_system = 3
        entry.external_attr = (stat.S_IFREG | 0o644) << 16
        with ZipFile(archive, "a") as zipped:
            zipped.writestr(entry, data)

    def test_windows_pack_refuses_a_bad_shipping_binary(self):
        data = pe_image("windows-x64", normal=("vcruntime140.dll",))
        with self.assertRaisesRegex(ValueError, r"ck-thalamus-harness\.exe: normal imports: .*vcruntime140.dll"):
            self.pack("windows-x64", image=data)

    def test_windows_assembly_refuses_delay_import_in_nested_helper_despite_matching_checksum(self):
        target = "windows-arm64"
        archive = self.pack(target)
        helper = "pi-extension/thalamus/native/tools/helper.NODE"
        self.append_host_member(archive, helper, pe_image(target, delay=("CONCRT140.dll",)))
        archive.with_suffix(".zip.sha256").write_text(self.sidecar(archive))
        files = [*assets.host_files(self.revision), helper]
        with patch.object(assets, "host_files", return_value=files):
            with self.assertRaisesRegex(ValueError, r"helper\.NODE: delay-load imports: .*CONCRT140.dll"):
                assets.assemble(argparse.Namespace(directory=self.built, output=self.output,
                                                    revision=self.revision, targets=[target]))
        self.assertFalse(self.output.exists())

    def test_windows_verification_refuses_missing_helpers_and_opaque_payloads_before_probing(self):
        target = "windows-x64"
        for name, data, message in (
            ("helper.exe", None, r"missing .*helper.exe"),
            ("helper.dll", b"not a PE", r"helper.dll: missing or truncated DOS/PE header"),
            ("helper.dll", pe_image(target, normal=("UCRTBASE.dll",)), None),
            ("VCRUNTIME140.dll", pe_image(target), r"ships an MSVC runtime DLL"),
            ("bundle.zip", b"PK\x05\x06" + bytes(18), r"unsupported Windows release member type"),
            ("bundle.ts", b"PK\x05\x06" + bytes(18), r"expected text, not a binary container"),
            ("source.ts", b"// MZ is just text\n", None),
            ("source.ts", b"// " + pe_image(target), r"embedded PE at file offset 0x3"),
        ):
            with self.subTest(name=name, message=message):
                archive = self.pack(target)
                helper = f"pi-extension/thalamus/nested/{name}"
                if data is not None:
                    self.append_host_member(archive, helper, data)
                version = f"{BINARY} {VERSION} (commit {self.revision})"
                files = [*assets.host_files(self.revision), helper]
                with patch.object(assets, "host_files", return_value=files), \
                     patch.object(assets.subprocess, "check_output", return_value=version) as probe, \
                     patch.object(assets, "probe_host_files"):
                    if message:
                        with self.assertRaisesRegex(ValueError, message):
                            self.verify(target)
                        probe.assert_not_called()
                    else:
                        self.verify(target)
                        probe.assert_called_once()
                sidecar = archive.with_suffix(".zip.sha256")
                self.assertEqual(sidecar.exists(), message is None)
                sidecar.unlink(missing_ok=True)
                archive.unlink()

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
