#!/usr/bin/env python3
"""Refuse to place a gateway binary that isn't signed with hardened runtime.

A module's launch nonce is its identity towards the daemon. The fleet keeps it out of the
environment by handing it over a pipe, but that alone isn't a boundary: on macOS a same-user
debugger can attach to an unhardened process and read the nonce from the pipe or from memory.
Hardened runtime without the `get-task-allow` entitlement is what refuses that attach, so every
placed module binary must carry both halves.

The check reads the binary that will actually run, not the staged copy. Any step that re-signs
with `codesign --force` and no `-o runtime` strips the flag silently, so a staging-time check
proves nothing about the placed file.

Signature checks read the given path; the smoke executes a temporary hard link:
  - `codesign --verify --strict` passes;
  - the code directory's flags include `runtime`;
  - the entitlements don't grant `com.apple.security.get-task-allow`;
  - with --smoke, a `ckdev-thalamus` hard link starts: `--help` exits 0 within 30 s.
    Only production binaries in the fleet bin directory may run with a `ck-` name.
    A hardened build can be
    killed at launch or at first use of something the runtime forbids, and a flags check
    can't see that. The gateway links only system libraries and uses no JIT or unsigned code,
    so starting is its whole exception path; the live check before placement is still a real
    turn through the rig.

Exit codes: 0 safe to place, 1 refused, 2 could not measure (treat as refused).

Usage:
  hardened_signing_check.py --binary <ck-thalamus> [--smoke]
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import plistlib
import re
import subprocess
import sys
import tempfile

GET_TASK_ALLOW = "com.apple.security.get-task-allow"


class CannotMeasure(Exception):
    pass


def run(cmd: list[str], timeout: int = 30) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(cmd, capture_output=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as err:
        raise CannotMeasure(f"{' '.join(cmd)}: {err}") from err


def code_directory_flags(codesign_display: str) -> set[str]:
    """The named flags from `codesign -dv` output, e.g. `flags=0x10002(adhoc,runtime)`.

    `codesign -dv` writes its report to stderr, one `key=value` per line. The flags line
    carries a hex value and, when any flag is set, their names in parentheses.
    """
    match = re.search(r"^CodeDirectory .*\bflags=0x[0-9a-fA-F]+(?:\(([^)]*)\))?", codesign_display, re.M)
    if not match:
        raise CannotMeasure("codesign -dv printed no CodeDirectory flags line")
    names = match.group(1) or ""
    return {name.strip() for name in names.split(",") if name.strip()}


def grants_get_task_allow(entitlements_xml: bytes) -> bool:
    """Whether the entitlements plist grants get-task-allow.

    An unsigned-entitlements binary prints nothing, which means no entitlements at all.
    """
    if not entitlements_xml.strip():
        return False
    try:
        entitlements = plistlib.loads(entitlements_xml)
    except Exception as err:  # plistlib raises several unrelated types on bad input
        raise CannotMeasure(f"entitlements are not a readable plist: {err}") from err
    if not isinstance(entitlements, dict):
        raise CannotMeasure("entitlements plist is not a dictionary")
    return entitlements.get(GET_TASK_ALLOW) is True


def smoke_binary(binary: str) -> subprocess.CompletedProcess:
    """Run with a development name without changing the signature being measured."""
    try:
        scratch = Path(tempfile.gettempdir()) / "thalamus-tests"
        scratch.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="signing-smoke-", dir=scratch) as directory:
            executable = Path(directory) / "ckdev-thalamus"
            # A hard link preserves the exact staged signature. If linking is impossible,
            # refuse measurement rather than re-signing a copy and testing another signature.
            os.link(binary, executable)
            return run([str(executable), "--help"])
    except OSError as err:
        raise CannotMeasure(f"cannot stage development-named smoke binary: {err}") from err


def check(binary: str, smoke: bool) -> list[str]:
    """The reasons to refuse placement; empty when the binary is safe to place."""
    refusals: list[str] = []

    verify = run(["codesign", "--verify", "--strict", binary])
    if verify.returncode != 0:
        refusals.append(f"signature does not verify: {verify.stderr.decode(errors='replace').strip()}")

    display = run(["codesign", "-dv", "--verbose=2", binary])
    if display.returncode != 0:
        raise CannotMeasure(f"codesign -dv exited {display.returncode}")
    flags = code_directory_flags(display.stderr.decode(errors="replace"))
    print(f"flags: {','.join(sorted(flags)) or '(none)'}")
    if "runtime" not in flags:
        refusals.append("hardened runtime is not set (sign with `codesign ... -o runtime`)")

    entitlements = run(["codesign", "-d", "--entitlements", "-", "--xml", binary])
    if entitlements.returncode != 0:
        raise CannotMeasure(f"codesign --entitlements exited {entitlements.returncode}")
    if grants_get_task_allow(entitlements.stdout):
        refusals.append(f"entitlements grant {GET_TASK_ALLOW}, which re-opens debugger attach")

    if smoke:
        started = smoke_binary(binary)
        print(f"smoke: --help exited {started.returncode}")
        if started.returncode != 0:
            refusals.append(f"binary did not start cleanly: --help exited {started.returncode}")

    return refusals


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", required=True, help="the placed ck-thalamus to check")
    parser.add_argument("--smoke", action="store_true", help="also start the binary once")
    args = parser.parse_args(argv)
    try:
        refusals = check(args.binary, args.smoke)
    except CannotMeasure as err:
        print(f"could not measure: {err}")
        return 2
    for reason in refusals:
        print(f"REFUSED: {reason}")
    if refusals:
        return 1
    print("safe to place: hardened runtime, no get-task-allow")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
