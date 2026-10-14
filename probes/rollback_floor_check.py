#!/usr/bin/env python3
"""Refuse to place a gateway build that would leave the rollback binary unable to open the store.

Migrations on `store.db` are a one-way door. The store refuses a namespace version newer than
the running binary's migration chain ("MID schema version N is ahead of binary migration chain
M"), and a new build migrates on first open. So a build that raises a chain the rollback binary
also owns makes the rollback refuse every turn. That happened on 2026-09-23 and was repaired by
hand-editing the store.

The floor is the store itself: the highest version recorded per namespace in
`cortexkit_schema_version`. The staged binary reports what it applies with
`ck-thalamus --migration-chains`. For every namespace present in both:

  - staged BELOW the store: the staged build cannot open the store at all. Refused.
  - staged ABOVE the store: after it migrates, a rollback that stops at the store's version
    cannot open it. Refused, unless --rollback names a binary that itself reports a chain at
    least as high as the staged one.
  - equal: safe.

A namespace only the staged build applies is a new chain, which older binaries ignore, so it is
safe. A namespace only the store holds is a leftover of removed code, which the staged build
ignores the same way. Both are listed rather than silently skipped.

A rollback binary that predates `--migration-chains` cannot report its chains. Its versions are
then taken from the store it last opened, which it migrated to its own chain ends; that is the
same comparison as having no --rollback at all, and is printed as such.

Exit codes: 0 safe to place, 1 refused, 2 could not measure (treat as refused).

Usage:
  rollback_floor_check.py --staged <ck-thalamus> --store <store.db> [--rollback <ck-thalamus>]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys


class CannotMeasure(Exception):
    pass


def binary_chains(binary: str) -> dict[str, int]:
    try:
        proc = subprocess.run(
            [binary, "--migration-chains"], capture_output=True, text=True, timeout=30
        )
    except (OSError, subprocess.TimeoutExpired) as err:
        raise CannotMeasure(f"{binary}: {err}") from err
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip().splitlines()[-1:] or ["no output"]
        raise CannotMeasure(f"{binary} exited {proc.returncode}: {detail[0]}")
    try:
        chains = json.loads(proc.stdout)
    except json.JSONDecodeError as err:
        raise CannotMeasure(f"{binary} printed no JSON object: {err}") from err
    if not isinstance(chains, dict) or not chains or not all(
        isinstance(v, int) for v in chains.values()
    ):
        raise CannotMeasure(f"{binary} printed {proc.stdout.strip()!r}, not namespace -> version")
    return chains


def read_versions(uri: str) -> list[tuple[str, int]]:
    conn = sqlite3.connect(uri, uri=True)
    try:
        return conn.execute(
            "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace"
        ).fetchall()
    finally:
        conn.close()


def store_versions(path: str) -> dict[str, int]:
    # Read-only URI: the live gateway holds this store, and the check must not write to it.
    try:
        rows = read_versions(f"file:{path}?mode=ro")
    except sqlite3.Error as err:
        # A fresh `sqlite3 .backup` of the store keeps its WAL journal mode but has no
        # -shm file, and a read-only open cannot create one, so it fails with "unable
        # to open database file". With no -wal file beside it there is nothing
        # unmerged, so reading the file as immutable sees exactly what is on disk.
        # With a -wal present that could hide committed data, so fail instead.
        if os.path.exists(f"{path}-wal"):
            raise CannotMeasure(f"{path}: {err}") from err
        try:
            rows = read_versions(f"file:{path}?mode=ro&immutable=1")
        except sqlite3.Error as retry_err:
            raise CannotMeasure(f"{path}: {err}; immutable read: {retry_err}") from retry_err
        print(f"{path}: read as immutable (WAL-mode copy with no -wal file)")
    if not rows:
        raise CannotMeasure(f"{path}: cortexkit_schema_version holds no rows")
    return {namespace: int(version) for namespace, version in rows}


def check(
    staged: dict[str, int], store: dict[str, int], rollback: dict[str, int] | None
) -> tuple[list[str], list[str]]:
    """Return (report lines, refusal reasons)."""
    lines: list[str] = []
    refusals: list[str] = []
    for namespace in sorted(set(staged) | set(store)):
        s, f = staged.get(namespace), store.get(namespace)
        if s is None:
            lines.append(f"  {namespace}: store {f}, not applied by staged (leftover, ignored)")
        elif f is None:
            lines.append(f"  {namespace}: staged {s}, not in store (new chain, rollback ignores it)")
        elif s < f:
            lines.append(f"  {namespace}: staged {s} < store {f}  REFUSED")
            refusals.append(f"{namespace}: staged build ends at {s} but the store is at {f}")
        elif s > f:
            r = rollback.get(namespace) if rollback else None
            if r is not None and r >= s:
                lines.append(f"  {namespace}: staged {s} > store {f}, rollback applies {r}: safe")
            else:
                lines.append(f"  {namespace}: staged {s} > store {f}  REFUSED")
                refusals.append(
                    f"{namespace}: staged build migrates {f} -> {s}, and the rollback "
                    f"{'stops at ' + str(r) if r is not None else 'is not known to reach it'}"
                )
        else:
            lines.append(f"  {namespace}: staged {s} = store {f}")
    return lines, refusals


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--staged", required=True, help="the ck-thalamus about to be placed")
    parser.add_argument("--store", required=True, help="the production store.db")
    parser.add_argument("--rollback", help="the ck-thalamus kept as rollback")
    args = parser.parse_args(argv)

    try:
        staged = binary_chains(args.staged)
        store = store_versions(args.store)
    except CannotMeasure as err:
        print(f"COULD NOT MEASURE: {err}")
        return 2

    rollback: dict[str, int] | None = None
    if args.rollback:
        try:
            rollback = binary_chains(args.rollback)
            print(f"rollback reports its chains: {json.dumps(rollback, sort_keys=True)}")
        except CannotMeasure as err:
            print(f"rollback cannot report its chains ({err});")
            print("  using the store's versions as its chain ends, the chains it migrated to")

    print(f"staged chains: {len(staged)}, store namespaces: {len(store)}")
    lines, refusals = check(staged, store, rollback)
    print("\n".join(lines))
    if refusals:
        print("REFUSED:")
        for reason in refusals:
            print(f"  - {reason}")
        return 1
    print("SAFE: the staged build opens the store, and the rollback can open it afterwards")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
