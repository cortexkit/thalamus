#!/usr/bin/env python3
"""Drive one session long enough to accumulate many compartments, and check it stayed sane.

A single batch of turns folds a handful of times and proves the mechanism works once.
It says nothing about the regime this exists for: a conversation that has folded a dozen
times and carries dozens of compartments, where a defect in the newest fold can corrupt
history summarised long before it.

Batching is a working constraint rather than a design choice -- a single drive long
enough to reach that regime outlives the caps this runs under -- so the batches continue
one conversation instead of each starting its own. Without that they are many short
sessions, the per-session compartment count never rises, and the totals across the run
climb in a way that reads as progress.

Judges only the passes it produced, by recording where the captures stood before it
started. A run that inherited an earlier stage's conversation is still a legitimate long
session; a run that graded the earlier stage's passes would be reporting on someone
else's work.
"""

import argparse
import glob
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from assert_compartments import compartments_in, exchange_of, session_of  # noqa: E402


def newest_exchange(captures):
    seen = [exchange_of(f) for f in glob.glob(os.path.join(captures, "*fwd-body*"))]
    return max(seen) if seen else -1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--captures", default="/state/data/thalamus/aiproxy-dump")
    ap.add_argument("--corpus", default="/corpus")
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--turns", type=int, default=10)
    ap.add_argument(
        "--min-compartments",
        type=int,
        default=10,
        help="the regime this run is asserting about; short of it the properties held "
        "but not where they were being asked about",
    )
    ap.add_argument(
        "--since",
        type=int,
        default=None,
        help="first exchange id to judge; defaults to whatever this run itself produces. "
        "Only needed to check this script against prepared captures, since otherwise "
        "its baseline is taken before driving and no prepared pass is ever in scope",
    )
    args = ap.parse_args()

    since = args.since if args.since is not None else newest_exchange(args.captures) + 1

    for round_index in range(args.rounds):
        result = subprocess.run(
            [
                sys.executable,
                os.path.join(os.path.dirname(os.path.abspath(__file__)), "drive.py"),
                "--turns", str(args.turns),
                "--corpus", args.corpus,
                "--continue-session",
            ],
            capture_output=True,
            text=True,
            cwd="/state/work",
        )
        if result.returncode != 0:
            print(
                f"REFUSED: batch {round_index + 1} of {args.rounds} did not run, so the "
                f"session never reached the length being asserted about\n"
                f"{result.stdout[-400:]}{result.stderr[-400:]}"
            )
            return 2

    passes = []
    for path in sorted(glob.glob(os.path.join(args.captures, "*fwd-body*")), key=exchange_of):
        if exchange_of(path) < since:
            continue
        found = compartments_in(path)
        if found:
            passes.append((exchange_of(path), session_of(path), found))

    if not passes:
        print("REFUSED: no pass carried folded history, so nothing accumulated to check")
        return 2

    highest = max(len(found) for _, _, found in passes)
    growth = sorted({len(found) for _, _, found in passes})

    failures = []
    checks = 0
    newest_by_session = {}
    for exchange, session, found in passes:
        checks += 1
        if found != sorted(found):
            failures.append(f"ex{exchange}: compartments out of order: {found}")

        checks += 1
        if len(set(found)) != len(found):
            failures.append(f"ex{exchange}: a compartment range appears twice: {found}")

        checks += 1
        overlaps = [
            (found[i], found[i + 1])
            for i in range(len(found) - 1)
            if found[i][1] >= found[i + 1][0]
        ]
        if overlaps:
            failures.append(f"ex{exchange}: compartments claim the same ordinals: {overlaps}")

        checks += 1
        covered = max(end for _, end in found)
        seen = newest_by_session.get(session, -1)
        if covered < seen:
            failures.append(
                f"ex{exchange} (session {session[:8]}): coverage went BACKWARDS, "
                f"newest folded ordinal {covered} after {seen}"
            )
        newest_by_session[session] = max(seen, covered)

    print(f"  batches driven: {args.rounds} x {args.turns} turns, continuing one conversation")
    print(f"  passes carrying folded history: {len(passes)}")
    print(f"  compartment counts reached: {growth}")
    print(f"  highest: {highest}")

    if highest < args.min_compartments:
        print(
            f"REFUSED: reached {highest} compartments, short of {args.min_compartments}. "
            "The properties held, but not in the regime this run is about -- drive more "
            "rounds, or raise the reported usage so the harness folds sooner"
        )
        return 2

    if failures:
        print(f"\n{len(failures)} of {checks} checks FAILED")
        for failure in failures:
            print(f"  FAIL  {failure}")
        return 1

    print(f"\nall {checks} checks passed across {len(passes)} folding passes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
