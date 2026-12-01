#!/usr/bin/env python3
"""Reserve room for the Windows checkout directory in every tracked path."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

LIMIT = 160


def main(root: Path | None = None) -> int:
    root = root if root is not None else Path(__file__).resolve().parents[1]
    try:
        tracked = subprocess.run(
            ["git", "ls-files", "-z"], cwd=root, check=True, stdout=subprocess.PIPE
        ).stdout.decode("utf-8").split("\0")
    except (OSError, UnicodeError, subprocess.CalledProcessError) as error:
        print(f"path lengths: could not list tracked paths: {error}", file=sys.stderr)
        return 2

    checked = violations = 0
    for path in filter(None, tracked):
        checked += 1
        # Windows measures its path limit in UTF-16 code units, not Unicode code points.
        length = len(path.encode("utf-16-le")) // 2
        if length > LIMIT:
            violations += 1
            print(f"{path!r}: {length} characters; maximum is {LIMIT}", file=sys.stderr)

    if violations:
        print(f"path lengths: {violations} violation(s) in {checked} tracked paths", file=sys.stderr)
        return 1
    print(f"path lengths: checked {checked} tracked paths; all at most {LIMIT} characters")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
