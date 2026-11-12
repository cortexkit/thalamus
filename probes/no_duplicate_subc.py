#!/usr/bin/env python3
"""Refuse multiple versions of any subc package in Cargo.lock, without compiling.

Wire types must have one identity across the workspace. In particular subc-os
caches a launch nonce read from a pipe that can be consumed only once per process.
Two versions would have separate caches and the second reader would fail.
"""

import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def versions(lock: dict) -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for package in lock["package"]:
        if package["name"].startswith("subc-"):
            found.setdefault(package["name"], set()).add(package["version"])
    return found


def check(lock: dict) -> int:
    found = versions(lock)
    if not found:
        print("no subc packages found; cannot verify a shared protocol line", file=sys.stderr)
        return 2
    duplicate = False
    for name, releases in sorted(found.items()):
        if len(releases) > 1:
            print(f"refused: {name} has multiple versions: {', '.join(sorted(releases))}")
            duplicate = True
    if duplicate:
        return 1
    print(f"all {len(found)} subc packages have exactly one version")
    return 0


def main() -> int:
    try:
        with (ROOT / "Cargo.lock").open("rb") as source:
            return check(tomllib.load(source))
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"could not check subc versions: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
