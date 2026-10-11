#!/usr/bin/env python3
"""Refuse test and source code that runs a production-named ck- binary.

Cargo-provided test binary paths are permitted only at the integration-test call sites
that pass them directly to `ckdev_binary`. The scan includes comments as well as code
so that a production path cannot be reintroduced as an example or workaround.

Exit 0 when every inspected Rust source is safe.
Exit 1 when a production-named binary path appears outside an approved ckdev_binary call.
Exit 2 when the probe cannot refuse its planted controls or has nothing to inspect.
"""

from __future__ import annotations

import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CARGO_BINARY_CALLERS = {
    Path("crates/thalamus-module/tests/real_daemon_e2e.rs"),
    Path("crates/thalamus-module/tests/version.rs"),
    # The process-split measurements start the gateway the same way (built only with
    # --features split-spike).
    Path("crates/thalamus-module/tests/harness_split_spike.rs"),
}
CARGO_BINARY_STAGING = re.compile(
    r'\s*(?:let\s+\w+\s*=\s*)?ckdev_binary\(env!\("CARGO_BIN_EXE_ck-thalamus"\)\);?\s*'
)
HARNESS_BINARY_CALLERS = {
    Path("crates/thalamus-harness-module/tests/cli.rs"),
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e.rs"),
}
HARNESS_BINARY_STAGING = re.compile(
    r'\s*(?:let\s+\w+\s*=\s*)?ckdev_binary\(env!\("CARGO_BIN_EXE_ck-thalamus-harness"\)\);?\s*'
)
FORBIDDEN_PATTERNS = (
    re.compile(r"CARGO_BIN_EXE_ck-"),
    re.compile(r"target/(?:debug|release)/ck-"),
)


def rust_sources(root: Path) -> list[Path]:
    """Return the Rust files in crate source and integration-test trees."""
    files = set(root.glob("crates/**/tests/**/*.rs"))
    files.update(root.glob("crates/**/src/**/*.rs"))
    return sorted(files)


def scan_tree(root: Path) -> tuple[int, list[tuple[Path, int, str]]]:
    """Count inspected Rust files and return forbidden occurrences with line numbers."""
    files = rust_sources(root)
    violations = []
    for path in files:
        relative = path.relative_to(root)
        for line_number, line in enumerate(path.read_text().splitlines(), start=1):
            cargo_path_is_staged = (
                relative in CARGO_BINARY_CALLERS and CARGO_BINARY_STAGING.fullmatch(line)
            ) or (
                relative in HARNESS_BINARY_CALLERS and HARNESS_BINARY_STAGING.fullmatch(line)
            )
            if any(pattern.search(line) for pattern in FORBIDDEN_PATTERNS) and not cargo_path_is_staged:
                violations.append((path, line_number, line.strip()))
    return len(files), violations


def planted_controls_are_refused() -> bool:
    """Check direct Cargo execution, a written target path, and the helper exception."""
    with tempfile.TemporaryDirectory(prefix="ckdev-test-names-") as directory:
        root = Path(directory)
        direct = root / "crates/sample/tests/direct.rs"
        direct.parent.mkdir(parents=True)
        direct.write_text(
            'use std::process::Command;\n'
            '#[test] fn launches_gateway() {\n'
            '    let _child = Command::new(env!("CARGO_BIN_EXE_ck-thalamus"));\n'
            '}\n'
        )

        written = root / "crates/sample/src/written_path.rs"
        written.parent.mkdir(parents=True)
        written.write_text('const BINARY: &str = "target/debug/ck-subc";\n')

        staged = root / "crates/thalamus-module/tests/version.rs"
        staged.parent.mkdir(parents=True)
        staged.write_text(
            'let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));\n'
            'let unwrapped = env!("CARGO_BIN_EXE_ck-thalamus");\n'
        )

        harness = root / "crates/thalamus-harness-module/tests/cli.rs"
        harness.parent.mkdir(parents=True)
        harness.write_text(
            'let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));\n'
            'let unwrapped = env!("CARGO_BIN_EXE_ck-thalamus-harness");\n'
        )

        checked, violations = scan_tree(root)
        names = {path.relative_to(root).as_posix() for path, _, _ in violations}
        expected = {
            "crates/sample/tests/direct.rs",
            "crates/sample/src/written_path.rs",
            "crates/thalamus-module/tests/version.rs",
            "crates/thalamus-harness-module/tests/cli.rs",
        }
        return checked == 4 and names == expected and len(violations) == 4


def main() -> int:
    if not planted_controls_are_refused():
        print("could not refuse the planted ck- binary paths", file=sys.stderr)
        return 2

    try:
        checked, violations = scan_tree(ROOT)
    except OSError as error:
        print(f"could not scan Rust sources: {error}", file=sys.stderr)
        return 2

    print(f"planted controls refused; scanned {checked} Rust source files")
    if checked == 0:
        print("no Rust source files were scanned", file=sys.stderr)
        return 2
    if violations:
        for path, line_number, line in violations:
            print(f"refused: {path.relative_to(ROOT)}:{line_number}: {line}")
        return 1
    print("no production-named ck- binary paths found outside approved ckdev_binary call sites")
    return 0


if __name__ == "__main__":
    sys.exit(main())
