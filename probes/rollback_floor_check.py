#!/usr/bin/env python3
"""Refuse to place a ck-thalamus-harness build that would leave the rollback binary unable to open the store.

Migrations on `store.db` are a one-way door. The module refuses a store that records a
namespace version newer than the running binary's migration chain, and a new build migrates
the store on first open. So a build that raises a chain the rollback binary also owns makes
the rollback refuse the store, and it serves no sessions.

The floor is the store itself: the highest version recorded per namespace in
`cortexkit_schema_version`. The staged binary reports what it applies with
`ck-thalamus-harness --migration-chains`. For every namespace present in both:

  - staged BELOW the store: the staged build cannot open the store at all. Refused.
  - staged ABOVE the store: after it migrates, a rollback that stops at the store's version
    cannot open it. Refused, unless --rollback names a binary that itself reports a chain at
    least as high as the staged one.
  - equal: safe.

A namespace only the staged build applies is a new chain, which older binaries ignore, so it is
normally safe. Runner windows are an exception. A build that knows `runner_window` can drop
a session's earliest message rows (pruning it); older runners require every row from the
first, so they cannot open a store holding a pruned session. Such a store needs both the
staged build and the rollback to report `runner_window` or `thalamus_ledger`.
A harness move with sealed parts is another. A build without `thalamus_closed_parts` would start
its destination numbering messages from 1 and lose the sealed ones, so an open move must be
finished or aborted before such a build may run.
An unfinished re-import or release of a never-started import likewise requires
`thalamus_import_deletion`. Completed imports do not require it.
A namespace only the store holds is a leftover of removed code, which the staged build
ignores the same way. Both are listed rather than silently skipped.

A rollback binary that can't report its chains (missing, not executable, timed out, crashed,
or printed something other than its chains) has not been measured, and the check answers
COULD NOT MEASURE. A rollback build that truly predates `--migration-chains` is named with
--rollback-predates-chains. If it cannot report its chains, the check continues with
unknown rollback versions, just as when no --rollback is supplied. An advancing shared
chain or pruned runner history still causes a refusal.

The store's removals journal is checked too. A module on cortexkit-store 0.4.0 or later can
record each deletion that must survive a restore in `<store dir>/removals/journal`, and the
database records how far it has applied that journal (`cortexkit_removals`). Neither is a
migration chain, so the comparison above cannot see them. The check prints what it finds, and
refuses a store no 0.4 build would open: one that has applied removals while its journal is
missing, or whose journal ends before what the database has applied. An adopted journal is
otherwise not a refusal, but it is printed with what a rollback means for it: a build on
cortexkit-store before 0.4.0 opens the store and ignores the journal, so a removal it makes is
not journaled and an older `store.db` restored under it brings removed content back.

After the human-readable report, a refused check prints one line per refusal,

  REFUSAL <namespace> <required version> <code>

so a caller can match an approved exception against exactly one refusal. The codes are
staged_below_store, rollback_below_staged, rollback_unknown (the staged build raises the
chain and no measured rollback reaches it), removals_journal_missing, removals_journal_behind
(namespace `removals`, version the applied removals sequence), staged_sealed_move_unsupported and
rollback_sealed_move_unsupported (namespace `thalamus_closed_parts`, version 1),
staged_import_work_unsupported and rollback_import_work_unsupported (namespace
`thalamus_import_deletion`, version 1), and
staged_runner_window_unsupported and rollback_runner_window_unsupported (namespace
`runner_window`, version 1).

Exit codes: 0 safe to place, 1 refused, 2 could not measure (treat as refused).

Usage:
  rollback_floor_check.py --staged <ck-thalamus-harness> --store <store.db>
      [--rollback <ck-thalamus-harness> [--rollback-predates-chains]]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path


class CannotMeasure(Exception):
    pass


class Refusal:
    """One reason the check refuses: the namespace and version it concerns, a code naming
    which rule refused, and the sentence the report prints."""

    def __init__(self, namespace: str, required: int, code: str, reason: str) -> None:
        self.namespace = namespace
        self.required = required
        self.code = code
        self.reason = reason

    def __str__(self) -> str:
        return self.reason

    def line(self) -> str:
        return f"REFUSAL {self.namespace} {self.required} {self.code}"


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
        isinstance(v, int) and not isinstance(v, bool) for v in chains.values()
    ):
        raise CannotMeasure(f"{binary} printed {proc.stdout.strip()!r}, not namespace -> version")
    return chains


def store_uri(path: str, more: str = "") -> str:
    """The read-only SQLite URI of the file `path`. SQLite decodes `%20` in a URI and ends the
    path at `?` or `#`, so a path put in as it is could name another file."""
    return f"{Path(path).absolute().as_uri()}?mode=ro{more}"


def read_versions(uri: str) -> list[tuple[str, int]]:
    return read_store(uri)[0]


def read_store(uri: str) -> tuple[list[tuple[str, int]], int]:
    """The namespace versions, and the removals sequence the database has applied (0 when
    it has never applied one)."""
    conn = sqlite3.connect(uri, uri=True)
    try:
        versions = conn.execute(
            "SELECT namespace, MAX(version) FROM cortexkit_schema_version GROUP BY namespace"
        ).fetchall()
        applied = 0
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='cortexkit_removals'"
        ).fetchone():
            row = conn.execute(
                "SELECT applied_removal_seq FROM cortexkit_removals WHERE id = 1"
            ).fetchone()
            applied = max(int(row[0]), 0) if row else 0
        return versions, applied
    finally:
        conn.close()


def store_state(path: str) -> tuple[dict[str, int], int]:
    # Read-only URI: the live module holds this store, and the check must not write to it.
    try:
        rows, applied = read_store(store_uri(path))
    except sqlite3.Error as err:
        # A fresh `sqlite3 .backup` of the store keeps its WAL journal mode but has no
        # -shm file, and a read-only open cannot create one, so it fails with "unable
        # to open database file". With no -wal file beside it there is nothing
        # unmerged, so reading the file as immutable sees exactly what is on disk.
        # With a -wal present that could hide committed data, so fail instead.
        if os.path.exists(f"{path}-wal"):
            raise CannotMeasure(f"{path}: {err}") from err
        try:
            rows, applied = read_store(store_uri(path, "&immutable=1"))
        except sqlite3.Error as retry_err:
            raise CannotMeasure(f"{path}: {err}; immutable read: {retry_err}") from retry_err
        print(f"{path}: read as immutable (WAL-mode copy with no -wal file)")
    if not rows:
        raise CannotMeasure(f"{path}: cortexkit_schema_version holds no rows")
    return {namespace: int(version) for namespace, version in rows}, applied


def journal_records(path: str) -> int | None:
    """How many complete records the removals journal beside the store `path` holds, or
    None when there is no journal. A final line without a line end is a torn append, which
    the next open drops, so it is not counted."""
    journal = os.path.join(os.path.dirname(os.path.abspath(path)), "removals", "journal")
    try:
        with open(journal, "rb") as handle:
            data = handle.read()
    except FileNotFoundError:
        return None
    except OSError as err:
        raise CannotMeasure(f"{journal}: {err}") from err
    complete = data.count(b"\n")
    # The first complete line is the header; every later one is a record.
    return max(complete - 1, 0)


def pruned_runner_sessions(path: str) -> bool:
    """Check the first ordinal and entry count, not just whether migration was installed."""
    return store_holds(
        path, "harness_runner_window",
        "SELECT EXISTS(SELECT 1 FROM harness_runner_window w "
        "JOIN harness_runner_lineage l USING(session_ref,lineage) "
        "WHERE w.first_ordinal>0 AND l.entry_count>0)",
    )


def open_sealed_moves(path: str) -> bool:
    """Whether a harness move with sealed parts was frozen and neither started nor aborted."""
    return store_holds(
        path, "harness_runner_sealed_move",
        "SELECT EXISTS(SELECT 1 FROM harness_runner_sealed_move WHERE left_at IS NULL)",
    )


def store_holds(path: str, table: str, query: str) -> bool:
    """The answer of `query`, False when the store has no `table`."""
    row = store_row(path, table, query)
    return bool(row and row[0])


def store_row(path: str, table: str, query: str) -> tuple | None:
    """One read-only query result, or None when the store predates the table."""
    def read(uri: str) -> tuple | None:
        conn = sqlite3.connect(uri, uri=True)
        try:
            if not conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone():
                return None
            return conn.execute(query).fetchone()
        finally:
            conn.close()

    try:
        return read(store_uri(path))
    except sqlite3.Error as err:
        if os.path.exists(f"{path}-wal"):
            raise CannotMeasure(f"{path}: {err}") from err
        try:
            return read(store_uri(path, "&immutable=1"))
        except sqlite3.Error as retry_err:
            raise CannotMeasure(f"{path}: {err}; immutable read: {retry_err}") from retry_err


def open_import_work(path: str) -> tuple[int, int]:
    """Count sources with an unfinished re-import, and installed chats awaiting release."""
    return store_row(
        path, "thalamus_import_deletion",
        "SELECT (SELECT COUNT(*) FROM ("
        " SELECT harness, session FROM thalamus_import_claim WHERE phase<>'installed'"
        " UNION SELECT harness, session FROM thalamus_import_preparation WHERE state IN ('preparing','ready')"
        ") JOIN thalamus_import_deletion USING (harness, session)),"
        " (SELECT COUNT(*) FROM thalamus_import_pending_release)",
    ) or (0, 0)


def check_runner_window(
    pruned: bool, staged: dict[str, int], rollback: dict[str, int] | None
) -> tuple[list[str], list[Refusal]]:
    if not pruned:
        return [], []
    # The squash folded runner_window into thalamus_ledger version 1.
    def supports_windows(chains: dict[str, int]) -> bool:
        return chains.get("runner_window", 0) >= 1 or chains.get("thalamus_ledger", 0) >= 1

    refusals = []
    if not supports_windows(staged):
        refusals.append(Refusal(
            "runner_window", 1, "staged_runner_window_unsupported",
            "staged_runner_window_unsupported: pruned runner sessions require runner_window or thalamus_ledger",
        ))
    if rollback is None or not supports_windows(rollback):
        refusals.append(Refusal(
            "runner_window", 1, "rollback_runner_window_unsupported",
            "rollback_runner_window_unsupported: pruned runner sessions require a rollback reporting runner_window or thalamus_ledger",
        ))
    return ["  runner windows: pruned session content; older runners cannot open this store"], refusals


def check_sealed_moves(
    is_open: bool, staged: dict[str, int], rollback: dict[str, int] | None
) -> tuple[list[str], list[Refusal]]:
    if not is_open:
        return [], []
    refusals = [
        Refusal(
            "thalamus_closed_parts", 1, f"{name}_sealed_move_unsupported",
            f"{name}_sealed_move_unsupported: finish or abort the open harness move with sealed "
            "parts first",
        )
        for name, chains in (("staged", staged), ("rollback", rollback))
        if chains is None or chains.get("thalamus_closed_parts", 0) < 1
    ]
    return ["  harness moves: one with sealed parts is open"], refusals


def check_import_work(
    open_work: tuple[int, int], staged: dict[str, int], rollback: dict[str, int] | None
) -> tuple[list[str], list[Refusal]]:
    reimports, releases = open_work
    if not (reimports or releases):
        return [], []
    counts = f"{reimports} open re-import(s) and {releases} owed release(s)"
    return [f"  imports: {counts}"], [
        Refusal(
            "thalamus_import_deletion", 1, f"{name}_import_work_unsupported",
            f"{name}_import_work_unsupported: {counts}; keep the current module running "
            "so unfinished imports and releases can finish, then retry the check",
        )
        for name, chains in (("staged", staged), ("rollback", rollback))
        if chains is None or chains.get("thalamus_import_deletion", 0) < 1
    ]


def check_removals(applied: int, records: int | None) -> tuple[list[str], list[Refusal]]:
    """Return (report lines, refusal reasons) for the store's removals journal."""
    if records is None and applied == 0:
        return ["  removals journal: none (the store has not adopted one)"], []
    if records is None:
        return (
            [f"  removals journal: MISSING, but the store has applied removals up to {applied}  REFUSED"],
            [Refusal(
                "removals", applied, "removals_journal_missing",
                f"removals: the store has applied removals up to {applied} and removals/journal "
                "is missing beside it; every build on cortexkit-store 0.4 refuses to open it",
            )],
        )
    if records < applied:
        return (
            [f"  removals journal: {records} records, store applied {applied}  REFUSED"],
            [Refusal(
                "removals", applied, "removals_journal_behind",
                f"removals: the journal ends at record {records}, before the {applied} the "
                "store has applied; every build on cortexkit-store 0.4 refuses to open it",
            )],
        )
    return (
        [
            f"  removals journal: {records} records, store applied {applied}",
            "    a rollback built on cortexkit-store before 0.4.0 opens this store and ignores "
            "the journal: removals it makes are not journaled, and an older store.db restored "
            "under it brings back what the journal removed",
            "    a build on cortexkit-store 0.4 without a removals handler refuses this store "
            "(RemovalsHandlerRequired)",
        ],
        [],
    )


def check(
    staged: dict[str, int], store: dict[str, int], rollback: dict[str, int] | None
) -> tuple[list[str], list[Refusal]]:
    """Return (report lines, refusals)."""
    lines: list[str] = []
    refusals: list[Refusal] = []
    for namespace in sorted(set(staged) | set(store)):
        s, f = staged.get(namespace), store.get(namespace)
        if s is None:
            lines.append(f"  {namespace}: store {f}, not applied by staged (leftover, ignored)")
        elif f is None:
            lines.append(f"  {namespace}: staged {s}, not in store (new chain, rollback ignores it)")
        elif s < f:
            lines.append(f"  {namespace}: staged {s} < store {f}  REFUSED")
            refusals.append(Refusal(
                namespace, f, "staged_below_store",
                f"{namespace}: staged build ends at {s} but the store is at {f}",
            ))
        elif s > f:
            r = rollback.get(namespace) if rollback else None
            if r is not None and r >= s:
                lines.append(f"  {namespace}: staged {s} > store {f}, rollback applies {r}: safe")
            else:
                lines.append(f"  {namespace}: staged {s} > store {f}  REFUSED")
                refusals.append(Refusal(
                    namespace, s, "rollback_below_staged" if r is not None else "rollback_unknown",
                    f"{namespace}: staged build migrates {f} -> {s}, and the rollback "
                    f"{'stops at ' + str(r) if r is not None else 'is not known to reach it'}",
                ))
        else:
            lines.append(f"  {namespace}: staged {s} = store {f}")
    return lines, refusals


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--staged", required=True, help="the ck-thalamus-harness about to be placed")
    parser.add_argument("--store", required=True, help="the production store.db")
    parser.add_argument("--rollback", help="the ck-thalamus-harness kept as rollback")
    parser.add_argument(
        "--rollback-predates-chains",
        action="store_true",
        help="the rollback build predates --migration-chains: when it can't report its "
        "chains, continue with unknown rollback versions",
    )
    args = parser.parse_args(argv)
    if args.rollback_predates_chains and not args.rollback:
        parser.error("--rollback-predates-chains names a property of --rollback, which is missing")

    try:
        staged = binary_chains(args.staged)
        store, applied = store_state(args.store)
        records = journal_records(args.store)
        pruned = pruned_runner_sessions(args.store)
        moving = open_sealed_moves(args.store)
        importing = open_import_work(args.store)
    except CannotMeasure as err:
        print(f"COULD NOT MEASURE: {err}")
        return 2

    rollback: dict[str, int] | None = None
    if args.rollback:
        try:
            rollback = binary_chains(args.rollback)
            print(f"rollback reports its chains: {json.dumps(rollback, sort_keys=True)}")
        except CannotMeasure as err:
            if not args.rollback_predates_chains:
                # A rollback that can't be measured is not shown to be an older build: it
                # may be missing, broken or unrunnable. Only the operator's statement that
                # it predates the option lets the store stand in for its chains.
                print(f"COULD NOT MEASURE: the rollback cannot report its chains: {err}")
                print("  a rollback build that predates --migration-chains is named with "
                      "--rollback-predates-chains")
                return 2
            print(f"rollback cannot report its chains ({err});")
            print("  --rollback-predates-chains was given: continuing with unknown rollback versions")
        else:
            if args.rollback_predates_chains:
                print("  --rollback-predates-chains was given, but the rollback reports its "
                      "chains; they are used")

    print(f"staged chains: {len(staged)}, store namespaces: {len(store)}")
    lines, refusals = check(staged, store, rollback)
    removal_lines, removal_refusals = check_removals(applied, records)
    window_lines, window_refusals = check_runner_window(pruned, staged, rollback)
    lines += removal_lines
    refusals += removal_refusals
    lines += window_lines
    refusals += window_refusals
    move_lines, move_refusals = check_sealed_moves(moving, staged, rollback)
    lines += move_lines
    refusals += move_refusals
    import_lines, import_refusals = check_import_work(importing, staged, rollback)
    lines += import_lines
    refusals += import_refusals
    print("\n".join(lines))
    if refusals:
        print("REFUSED:")
        for reason in refusals:
            print(f"  - {reason}")
        for reason in refusals:
            print(reason.line())
        return 1
    print("SAFE: the staged build opens the store, and the rollback can open it afterwards")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
