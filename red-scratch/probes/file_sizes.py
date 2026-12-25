#!/usr/bin/env python3
"""Keep hand-written source files small enough to navigate and build quickly.

Files already over the limit may be recorded as ``path line_count`` in the
baseline, but cannot grow. Split them instead of raising their recorded counts.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path, PurePosixPath

LIMIT = 5000
BASELINE = Path("probes/file_sizes_baseline.txt")
SUFFIXES = {".rs", ".ts", ".mjs", ".py"}
EXEMPT_DIRECTORIES = {"tests", "test", "fixtures", "vendor", "generated"}
GENERATED_MARKER = re.compile(
    r"^\s*(?://|#|/\*|\*)\s*(?:@generated\b|"
    r"(?:code generated|(?:this file (?:is|was) )?(?:automatically )?generated)\b"
    r".*do not edit)",
    re.IGNORECASE,
)


def exempt_path(path: str) -> bool:
    source = PurePosixPath(path)
    name = source.name
    return (
        source.suffix not in SUFFIXES
        or bool(EXEMPT_DIRECTORIES.intersection(source.parts[:-1]))
        or name == "tests.rs"
        or name.endswith("_tests.rs")
        or (name.startswith("tests_") and name.endswith(".rs"))
        or name.endswith(".test.ts")
    )


def generated(data: bytes) -> bool:
    # Only a header comment can exempt a file; a string in its body cannot hide it.
    header = data.decode("utf-8", errors="replace").splitlines()[:20]
    return any(GENERATED_MARKER.match(line) for line in header)


def read_baseline(root: Path) -> dict[str, int]:
    baseline = {}
    for number, line in enumerate((root / BASELINE).read_text().splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        try:
            path, count = line.rsplit(maxsplit=1)
            count = int(count)
            if count < LIMIT or path in baseline:
                raise ValueError("duplicate path or count below the limit")
        except ValueError as error:
            raise ValueError(f"{BASELINE}:{number}: invalid baseline entry: {line}") from error
        baseline[path] = count
    return baseline


def scan(root: Path) -> tuple[list[str], int]:
    baseline = read_baseline(root)
    tracked = subprocess.run(
        ["git", "ls-files", "-z", "--", "*.rs", "*.ts", "*.mjs", "*.py"],
        cwd=root,
        check=True,
        stdout=subprocess.PIPE,
    ).stdout.decode("utf-8").split("\0")
    violations = []
    checked = 0
    for path in tracked:
        if not path or exempt_path(path):
            continue
        data = (root / path).read_bytes()
        if generated(data):
            continue
        checked += 1
        lines = data.count(b"\n") + int(bool(data) and not data.endswith(b"\n"))
        maximum = baseline.get(path, LIMIT - 1)
        if lines > maximum:
            reason = (
                f"baseline allows at most {maximum}"
                if path in baseline
                else f"must be below {LIMIT}"
            )
            violations.append(f"{path}: {lines} lines; {reason}; split the file")
    return violations, checked


def main(root: Path | None = None) -> int:
    root = root if root is not None else Path(__file__).resolve().parents[1]
    try:
        violations, checked = scan(root)
    except (OSError, UnicodeError, ValueError, subprocess.CalledProcessError) as error:
        print(f"file sizes: could not scan tracked sources: {error}", file=sys.stderr)
        return 2
    if violations:
        for violation in violations:
            print(violation, file=sys.stderr)
        print(f"file sizes: {len(violations)} violation(s) in {checked} source files", file=sys.stderr)
        return 1
    print(f"file sizes: checked {checked} hand-written source files; all within limits")
    return 0


if __name__ == "__main__":
    sys.exit(main())
