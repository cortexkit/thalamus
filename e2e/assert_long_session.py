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
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from assert_compartments import compartments_in, exchange_of, session_of  # noqa: E402


def newest_exchange(captures):
    seen = [exchange_of(f) for f in glob.glob(os.path.join(captures, "*-fwd-body"))]
    return max(seen) if seen else -1


# Anthropic accepts at most four cache breakpoints per request and rejects the whole turn
# past that. The count is assembled from two places that do not see each other: markers
# the harness authored and survive into the outbound body, and markers this gateway plans
# for the folded array. A budget computed before the two are combined can be correct and
# still overspend, which is how a five-marker body once reached a provider after the whole
# workspace suite passed.
PROVIDER_MARKER_CAP = 4


def markers_in(path):
    """Where a forwarded body carries cache breakpoints, or None if it cannot be read.

    Returns (system_indices, message_positions). A body with no markers is a real
    answer rather than a failed read: side-requests carry none and are not folded.

    A forwarded body is the request this gateway sent, so it is plain JSON. Only
    responses arrive compressed, and none are read here.
    """
    try:
        with open(path, encoding="utf-8", errors="replace") as handle:
            body = json.load(handle)
    except (OSError, ValueError):
        return None
    if not isinstance(body, dict):
        return None
    system = [
        i for i, block in enumerate(body.get("system") or [])
        if isinstance(block, dict) and block.get("cache_control")
    ]
    messages = []
    for i, message in enumerate(body.get("messages") or []):
        content = message.get("content")
        if not isinstance(content, list):
            continue
        for j, block in enumerate(content):
            if isinstance(block, dict) and block.get("cache_control"):
                messages.append((i, j))
    return system, messages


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
    for path in sorted(glob.glob(os.path.join(args.captures, "*-fwd-body")), key=exchange_of):
        if exchange_of(path) < since:
            continue
        found = compartments_in(path)
        if found:
            # Carry the path rather than rebuilding it from the exchange id later. Capture
            # files are zero-padded to a width that differs between a fresh container and a
            # long-lived gateway, so a reconstructed name is right in one and missing in the
            # other, and a missing file is indistinguishable from a body that cannot be read.
            passes.append((exchange_of(path), session_of(path), found, path))

    if not passes:
        print("REFUSED: no pass carried folded history, so nothing accumulated to check")
        return 2

    highest = max(len(found) for _, _, found, _ in passes)
    growth = sorted({len(found) for _, _, found, _ in passes})

    failures = []
    checks = 0
    newest_by_session = {}
    for exchange, session, found, _ in passes:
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

    # The cap alone is satisfied by placing no markers at all, and a gateway that stopped
    # anchoring would still be accepted by the provider. It would simply pay full price on
    # every turn, silently. So the budget is checked against a floor as well as a ceiling,
    # and the floor is checked where it matters: a pass carrying folded history has a
    # settled prefix worth anchoring, which is the whole reason the layout exists.
    unreadable = []
    for exchange, _, _, path in passes:
        found = markers_in(path)
        if found is None:
            unreadable.append(exchange)
            continue
        system, messages = found
        total = len(system) + len(messages)

        checks += 1
        if total > PROVIDER_MARKER_CAP:
            failures.append(
                f"ex{exchange}: {total} cache markers exceeds the provider cap of "
                f"{PROVIDER_MARKER_CAP}, which the provider refuses the whole turn for "
                f"(system {system}, messages {messages})"
            )

        checks += 1
        if total == 0:
            failures.append(
                f"ex{exchange}: a pass carrying folded history has NO cache markers, "
                f"so its settled prefix is re-read at full price every turn"
            )

        checks += 1
        if messages and not any(index == 0 for index, _ in messages):
            failures.append(
                f"ex{exchange}: folded history at messages[0] is not anchored "
                f"(markers at {messages}), and the stable prefix is the one worth caching"
            )

    if unreadable:
        print(
            f"REFUSED: {len(unreadable)} forwarded bodies could not be read "
            f"({unreadable[:4]}), so the marker budget went unchecked on them"
        )
        return 2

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
