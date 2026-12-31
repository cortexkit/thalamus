"""Package and verify Thalamus's installer assets on the release runners."""

import argparse
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile, ZipInfo

if __package__:
    from . import check_windows_pe
else:
    import check_windows_pe


ROOT = Path(__file__).resolve().parents[2]
BINARY = "ck-thalamus-harness"
RUNNERS = {
    "darwin-arm64": "macos-latest",
    "darwin-x64": "macos-15-intel",
    "linux-x64": "ubuntu-24.04",
    "linux-arm64": "ubuntu-24.04-arm",
    "windows-x64": "windows-latest",
    "windows-arm64": "windows-11-arm",
}
# Where a target is built, if not on its own system. The tool that collects the notices has no
# release for Intel Macs, and Apple silicon builds in half the time.
BUILDERS = {"darwin-x64": "macos-latest"}
# The Rust target each archive is built for, as the third-party notices name it.
TRIPLES = {
    "darwin-arm64": "aarch64-apple-darwin",
    "darwin-x64": "x86_64-apple-darwin",
    "linux-x64": "x86_64-unknown-linux-gnu",
    "linux-arm64": "aarch64-unknown-linux-gnu",
    "windows-x64": "x86_64-pc-windows-msvc",
    "windows-arm64": "aarch64-pc-windows-msvc",
}
MACOS_TARGETS = {"darwin-arm64", "darwin-x64"}
# The license texts of everything in the archive, written by the shared
# `third-party-notices` action before packaging and checked by it afterwards.
NOTICES = "THIRD-PARTY-NOTICES.md"
MACOS_APP = "Agent Foundational Toolkit.app"
MACOS_BINARY = f"{MACOS_APP}/Contents/MacOS/{BINARY}"
MACOS_NOTICES = f"{MACOS_APP}/Contents/Resources/{NOTICES}"
# The macos-module-app action checks the signature, notarization ticket and bundle metadata on macOS.
# Assembly on Linux still checks that only the files of the finished app are present.
MACOS_FILES = {
    MACOS_BINARY, MACOS_NOTICES,
    f"{MACOS_APP}/Contents/Info.plist",
    f"{MACOS_APP}/Contents/Resources/CortexKit.icns",
    f"{MACOS_APP}/Contents/_CodeSignature/CodeResources",
    f"{MACOS_APP}/Contents/CodeResources",
}
MACOS_DIRECTORIES = {f"{parent}/" for name in MACOS_FILES for parent in PurePosixPath(name).parents
                     if parent != PurePosixPath(".")}
HOST_TREES = ("opencode2-plugin/thalamus", "pi-extension/thalamus", "claude-code-plugin/thalamus")
OPENCODE, PI, CLAUDE = HOST_TREES
VENDOR = "vendor/compaction-view"
HOST_ENTRY_POINTS = (f"{OPENCODE}/index.ts", f"{OPENCODE}/loader/index.ts",
                     f"{PI}/index.ts", f"{PI}/loader/index.ts", f"{CLAUDE}/hooks/thalamus.mjs")
WASM_LOADERS = (f"{OPENCODE}/{VENDOR}/index.mjs", f"{PI}/{VENDOR}/index.mjs")
WASM_BINARIES = {f"{root}/{VENDOR}/compaction_view.wasm" for root in (OPENCODE, PI)}
REQUIRED_HOST_FILES = {
    *HOST_ENTRY_POINTS, *WASM_LOADERS, *WASM_BINARIES,
    f"{CLAUDE}/.claude-plugin/plugin.json", f"{CLAUDE}/hooks/hooks.json",
}
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
STORES = "scripts/release/stores.json"
FORMATS = "scripts/release/formats.json"
RESTORE = "scripts/release/restore.json"
# The documentation site takes each module's page from its newest release, under this
# asset name, with a SHA-256 sidecar like the archives.
MODULE_PAGE = "docs/module/thalamus-harness.md"
MODULE_PAGE_ASSET = "module-thalamus-harness.md"


def targets(publish_windows):
    return [target for target in RUNNERS if publish_windows or not target.startswith("windows-")]


def archive_path(directory, target):
    return directory / f"{BINARY}-{target}.zip"


def member_name(target):
    return f"{BINARY}.exe" if target.startswith("windows-") else BINARY


def validate_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")


def git_bytes(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def host_files(revision):
    validate_revision(revision)
    tracked = git_bytes("ls-tree", "-r", "-z", "--name-only", revision, "--", *HOST_TREES)
    files = sorted(
        name for name in tracked.decode("utf-8").split("\0")
        if name and not {"test", "tests", "node_modules"}.intersection(PurePosixPath(name).parts)
    )
    missing = REQUIRED_HOST_FILES.difference(files)
    if missing:
        raise ValueError(f"missing release host files in {revision}: {sorted(missing)}")
    return files


def pack(args):
    if args.target in MACOS_TARGETS:
        raise ValueError("macOS release ZIPs are built by the macos-module-app action")
    name = member_name(args.target)
    files = host_files(args.revision)
    # Read payload bytes from the release commit, not a runner's working tree
    # with npm installs, generated files or Windows line-ending conversion.
    snapshot = git_bytes("archive", "--format=tar", args.revision, "--", *files)
    args.directory.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive_path(args.directory, args.target), "x", ZIP_DEFLATED) as archive:
        archive.write(args.source / name, arcname=name)
        archive.write(args.notices, arcname=NOTICES)
        with tarfile.open(fileobj=BytesIO(snapshot)) as source:
            for member in source:
                if member.isdir():
                    continue
                if not member.isfile():
                    raise ValueError(f"host file is not a regular file: {member.name}")
                entry = ZipInfo(member.name)
                entry.create_system = 3
                entry.external_attr = (stat.S_IFREG | member.mode) << 16
                payload = source.extractfile(member)
                if payload is None:
                    raise ValueError(f"cannot read host file: {member.name}")
                with payload:
                    archive.writestr(entry, payload.read(), compress_type=ZIP_DEFLATED)
        archive_members(archive, args.target, files)


def checksum(archive):
    digest = hashlib.sha256()
    with archive.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {archive.name}\n".encode("ascii")


def archive_members(archive, target, files):
    if target in MACOS_TARGETS:
        return macos_members(archive)
    binary = member_name(target)
    expected = {binary, NOTICES, *files}
    entries = archive.infolist()
    actual = {entry.filename for entry in entries}
    if actual != expected or len(entries) != len(expected):
        raise ValueError(f"{archive.filename}: wrong ZIP members: missing {sorted(expected - actual)}; "
                         f"unexpected {sorted(actual - expected)}; duplicates: {len(entries) - len(actual)}")
    for entry in entries:
        mode = entry.external_attr >> 16
        if (entry.filename != binary or not target.startswith("windows-")) and not stat.S_ISREG(mode):
            raise ValueError(f"{archive.filename}: {entry.filename} must be a regular file")
        if entry.filename == binary and (not entry.file_size or (
                not target.startswith("windows-") and not mode & stat.S_IXUSR)):
            raise ValueError(f"{archive.filename}: {binary} must be a nonempty executable")
        if entry.filename in {NOTICES, *REQUIRED_HOST_FILES} and not entry.file_size:
            raise ValueError(f"{archive.filename}: {entry.filename} must be nonempty")
    if target.startswith("windows-"):
        for entry in entries:
            check_windows_member(archive, target, entry)
    return entries


def macos_members(archive):
    entries = archive.infolist()
    names = {entry.filename for entry in entries}
    tops = {name.split("/", 1)[0] for name in names}
    if tops != {MACOS_APP}:
        raise ValueError(f"{archive.filename}: ZIP must contain only {MACOS_APP}; found {sorted(tops)}")
    missing = MACOS_FILES - names
    unexpected = names - MACOS_FILES - MACOS_DIRECTORIES
    if missing or unexpected or len(entries) != len(names):
        raise ValueError(f"{archive.filename}: wrong ZIP members: missing {sorted(missing)}; "
                         f"unexpected {sorted(unexpected)}; duplicates: {len(entries) - len(names)}")
    for entry in entries:
        name, mode = entry.filename, entry.external_attr >> 16
        if entry.is_dir():
            if not stat.S_ISDIR(mode) or entry.file_size or not mode & stat.S_IXUSR:
                raise ValueError(f"{archive.filename}: {name} must be a searchable directory with no payload")
            continue
        if not stat.S_ISREG(mode):
            raise ValueError(f"{archive.filename}: {name} must be a regular file")
        if name == MACOS_BINARY and mode & 0o111 != 0o111:
            raise ValueError(f"{archive.filename}: {name} must be executable for everyone")
        if not entry.file_size or (name == MACOS_NOTICES and not archive.read(entry).strip()):
            raise ValueError(f"{archive.filename}: {name} must be nonempty")
    return [entry for entry in entries if not entry.is_dir()]


def check_windows_member(archive, target, entry):
    label = f"{archive.filename}: {entry.filename}"
    suffix = PurePosixPath(entry.filename).suffix.lower()
    if suffix in check_windows_pe.PE_SUFFIXES:
        if suffix == ".dll":
            try:
                check_windows_pe.check_runtime_name(entry.filename)
            except ValueError as error:
                raise ValueError(f"{label}: {error}") from error
        check_windows_pe.inspect_image(archive.read(entry), target, label)
        return

    # Native files may live anywhere in the ZIP. The other shipped members are
    # UTF-8 host files and two known Wasm modules, not arbitrary containers.
    data = archive.read(entry)
    try:
        check_windows_pe.reject_embedded_pe(data)
        if entry.filename in WASM_BINARIES:
            if not data.startswith(b"\0asm\x01\0\0\0"):
                raise ValueError("expected a WebAssembly module")
        elif suffix in {".ts", ".mts", ".js", ".mjs", ".md", ".json", ".lock"} or entry.filename.endswith("LICENSE"):
            data.decode("utf-8")
            if re.search(rb"[\x00-\x08\x0b\x0c\x0e-\x1f]", data):
                raise ValueError("expected text, not a binary container")
        else:
            raise ValueError("unsupported Windows release member type")
    except ValueError as error:
        raise ValueError(f"{label}: {error}") from error


def probe_host_files(scratch):
    # Check imports from the extracted ZIP without installing npm dependencies
    # or signing in to a host. The Wasm loaders also instantiate the vendored
    # binaries using their relative paths.
    env = {key: value for key, value in os.environ.items() if key not in {"NODE_PATH", "NODE_OPTIONS"}}
    subprocess.run([
        "node", "--input-type=module", "-e", """
        import { pathToFileURL } from 'node:url';
        const [count, ...paths] = process.argv.slice(1);
        for (const path of paths.slice(0, Number(count))) await import(pathToFileURL(path));
        for (const path of paths.slice(Number(count))) await (await import(pathToFileURL(path))).load();
        """, str(len(HOST_ENTRY_POINTS)), *HOST_ENTRY_POINTS, *WASM_LOADERS,
    ], cwd=scratch, env=env, check=True, timeout=30)


def verify_target(args):
    validate_revision(args.revision)
    macos = args.target in MACOS_TARGETS
    files = [] if macos else host_files(args.revision)
    path = archive_path(args.directory, args.target)
    sidecar = path.with_suffix(".zip.sha256")
    # A signed macOS program needs its app and original executable name to run. Use /tmp
    # like the signing action: starting a fresh executable in macOS's $TMPDIR can stall.
    with tempfile.TemporaryDirectory(dir="/tmp" if macos else None) as scratch, ZipFile(path) as archive:
        binary = MACOS_BINARY if macos else member_name(args.target)
        executable = Path(scratch) / (binary if macos else f"ckdev-{binary.removeprefix('ck-')}")
        for entry in archive_members(archive, args.target, files):
            destination = executable if entry.filename == binary else Path(scratch) / entry.filename
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(entry) as source, destination.open("xb") as output:
                shutil.copyfileobj(source, output)
        executable.chmod(0o755)
        # On an Apple silicon Mac, Rosetta translates the whole Intel program at its first start.
        version = subprocess.check_output([str(executable), "--version"], text=True, timeout=300).strip()
        if version != f"{BINARY} {args.version} (commit {args.revision})":
            raise ValueError(f"{path}: unexpected --version for {args.revision}: {version!r}")
        if not macos:
            probe_host_files(scratch)
        print(f"{path.name}: {version}")
    expected_checksum = checksum(path)
    if macos and sidecar.exists():
        if sidecar.read_bytes() != expected_checksum:
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
    else:
        sidecar.write_bytes(expected_checksum)


def core_floor():
    floor = os.environ.get("THALAMUS_REQUIRES_CORE", "")
    if floor and not re.fullmatch(TRIPLET, floor):
        raise ValueError("THALAMUS_REQUIRES_CORE must be a MAJOR.MINOR.PATCH version")
    return floor


def assemble(args):
    validate_revision(args.revision)
    files = host_files(args.revision) if any(target not in MACOS_TARGETS for target in args.targets) else []
    floor = core_floor()
    archives = {target: archive_path(args.directory, target) for target in args.targets}
    expected = {name for path in archives.values() for name in (path.name, f"{path.name}.sha256")}
    actual = {path.name for path in args.directory.iterdir()}
    if actual != expected:
        raise ValueError(f"wrong asset inventory: missing {sorted(expected - actual)}; unexpected {sorted(actual - expected)}")
    for target, path in archives.items():
        sidecar = path.with_suffix(".zip.sha256")
        if sidecar.read_bytes() != checksum(path):
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
        with ZipFile(path) as archive:
            archive_members(archive, target, files)
            if archive.testzip() is not None:
                raise ValueError(f"{path}: ZIP integrity check failed")

    args.output.mkdir(parents=True)
    for path in archives.values():
        for source in (path, path.with_suffix(".zip.sha256")):
            shutil.copyfile(source, args.output / source.name)
    # The page as committed at the released revision, not the runner's working tree.
    page = args.output / MODULE_PAGE_ASSET
    page.write_bytes(git_bytes("show", f"{args.revision}:{MODULE_PAGE}"))
    page.with_name(f"{MODULE_PAGE_ASSET}.sha256").write_bytes(checksum(page))
    manifest: dict[str, object] = {
        "binaries": {BINARY: {"reports": args.revision}},
        # `ck upgrade` copies the databases named here before it replaces the program, so
        # that an undo can put back what the older program can open.
        "stores": json.loads(git_bytes("show", f"{args.revision}:{STORES}")),
        # Before an undo, `ck upgrade` compares these with what the files on the computer need.
        "formats": json.loads(git_bytes("show", f"{args.revision}:{FORMATS}")),
        # How the service brings this module's data back, read at the released revision.
        "restore": json.loads(git_bytes("show", f"{args.revision}:{RESTORE}")),
    }
    if floor:
        manifest["requires_core"] = floor
    (args.output / "release-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Verified {len(archives)} ZIPs and sidecars; prepared {len(list(args.output.iterdir()))} files in {args.output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    packaging = commands.add_parser("pack")
    packaging.add_argument("source", type=Path)
    packaging.add_argument("directory", type=Path)
    packaging.add_argument("target", choices=RUNNERS)
    packaging.add_argument("revision")
    packaging.add_argument("notices", type=Path)
    verification = commands.add_parser("verify-target")
    verification.add_argument("directory", type=Path)
    verification.add_argument("target", choices=RUNNERS)
    verification.add_argument("version")
    verification.add_argument("revision")
    matrix = commands.add_parser("matrix")
    matrix.add_argument("publish_windows", choices=("true", "false"))
    assembly = commands.add_parser("assemble")
    assembly.add_argument("directory", type=Path)
    assembly.add_argument("output", type=Path)
    assembly.add_argument("revision")
    selection = assembly.add_mutually_exclusive_group()
    selection.add_argument("--publish-windows", action="store_true")
    selection.add_argument("--dry-run-target", choices=RUNNERS, help="assemble only one target in local scratch")
    args = parser.parse_args()
    try:
        if args.command == "pack":
            pack(args)
        elif args.command == "verify-target":
            verify_target(args)
        elif args.command == "matrix":
            wanted = targets(args.publish_windows == "true")
            # The workflow adds each `include` row to the jobs of its target, so a job can have
            # values of its own beside these.
            print(json.dumps({"target": list(wanted),
                              "include": [{"target": target, "runner": RUNNERS[target],
                                           "builder": BUILDERS.get(target, RUNNERS[target]),
                                           "triple": TRIPLES[target]} for target in wanted]}))
        elif args.command == "assemble":
            args.targets = [args.dry_run_target] if args.dry_run_target else targets(args.publish_windows)
            assemble(args)
    except (BadZipFile, OSError, ValueError, tarfile.TarError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
