#!/usr/bin/env python3
"""Refuse multiple subc package versions in root and standalone probe Cargo locks.

Wire types must have one identity across the workspace. In particular subc-os
caches a launch nonce read from a pipe that can be consumed only once per process.
Two versions would have separate caches and the second reader would fail.

Each lock is checked independently, without compiling or updating it. A single
version does not prove a lock is fresh: `cargo tree --locked --depth 0` and
`cargo nextest list --locked` must still pass for each independent workspace.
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


def check(lock: dict, label: str = "Cargo.lock") -> int:
    found = versions(lock)
    if not found:
        print(f"{label}: no subc packages found; cannot verify a shared protocol line", file=sys.stderr)
        return 2
    duplicate = False
    for name, releases in sorted(found.items()):
        if len(releases) > 1:
            print(f"{label}: refused: {name} has multiple versions: {', '.join(sorted(releases))}")
            duplicate = True
    if duplicate:
        return 1
    protocol = ", ".join(sorted(found.get("subc-protocol", set())))
    detail = f" (subc-protocol {protocol})" if protocol else ""
    print(f"{label}: all {len(found)} subc packages have exactly one version{detail}")
    return 0


def main() -> int:
    try:
        result = 0
        for path in [ROOT / "Cargo.lock", *sorted(ROOT.glob("probes/*/Cargo.lock"))]:
            with path.open("rb") as source:
                result = max(result, check(tomllib.load(source), str(path.relative_to(ROOT))))
        return result
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"could not check subc versions: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
