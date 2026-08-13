#!/usr/bin/env python3
"""Check that injected history stays coherent as compartments accumulate.

Counting compartments at the end of a run says nothing about whether the tenth fold
corrupted the third. These are the properties that have to hold at EVERY fold, so the
check is per-pass and the run's verdict is the conjunction:

  ordered      ranges inside one block ascend, so a reader meets history in order
  disjoint     no two compartments claim the same ordinal, which would duplicate content
  unique       no range appears twice in one block
  monotonic    the newest ordinal covered never goes BACKWARDS between passes of one
               SESSION -- coverage may widen by merging, but content already folded
               cannot become unfolded, and a decrease means history was lost

The session qualifier on the last one is load-bearing rather than tidy. A capture
directory accumulates every conversation the gateway ever served, and two unrelated
sessions have no ordering between them at all: comparing across them reports a decrease
that means nothing, on data where nothing is wrong. Measured on real captures before
this was fixed -- 14 confident, specific, entirely spurious failures.

Merging is expected rather than a fault: hops collapse as they age, so a later pass can
carry FEWER compartments spanning the SAME ordinals. Counting alone would read that as
loss, which is why coverage is what gets asserted and the count is only reported.

Refuses rather than passing when the run is too short to have exercised anything, since
a session that never folded satisfies every property above vacuously.
"""

import argparse
import glob
import json
import os
import re
import sys

# Substring, not line-anchored: forwarded bodies are JSON, so the block's newlines are
# escaped and an anchored pattern matches nothing -- which reads as "no compartments"
# on a file that visibly contains them.
COMPARTMENT = re.compile(r"## (\d+)-(\d+) ")


def compartments_in(path):
    """The (start, end) ranges carried in one forwarded body, in the order written."""
    raw = open(path, encoding="utf-8", errors="replace").read()
    start = raw.find("<session-history")
    if start < 0:
        return None
    end = raw.find("</session-history", start)
    block = raw[start : end if end > 0 else len(raw)]
    return [(int(a), int(b)) for a, b in COMPARTMENT.findall(block)]


def exchange_of(path):
    name = os.path.basename(path)
    return int(name.split("-", 1)[0])


def session_of(path):
    """The conversation a capture belongs to, from its own metadata sidecar.

    Returns None when the sidecar is missing or unreadable, which is treated as its own
    session rather than pooled with the rest: pooling would silently recreate the
    cross-conversation comparison this exists to prevent.
    """
    meta = os.path.join(
        os.path.dirname(path), f"{exchange_of(path)}-req-meta.json"
    )
    try:
        with open(meta) as handle:
            headers = json.load(handle).get("headers") or []
    except (OSError, ValueError):
        return f"unknown:{exchange_of(path)}"
    for key, value in headers:
        if key.lower() == "x-claude-code-session-id":
            return value
    return f"unknown:{exchange_of(path)}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--captures", default="/state/thalamus/aiproxy-dump")
    ap.add_argument("--since", type=int, default=0, help="first exchange id of this run")
    ap.add_argument(
        "--min-folds",
        type=int,
        default=3,
        help="passes carrying history required before a verdict means anything",
    )
    ap.add_argument(
        "--min-compartments",
        type=int,
        default=0,
        help="highest compartment count the run must reach; 0 reports without requiring",
    )
    args = ap.parse_args()

    # Exactly "-fwd-body", not a prefix match. A body the provider refused is renamed to
    # "-fwd-body-rejected", and a trailing wildcard picks it up as though it had been
    # served. Those bytes never reached the model, so counting them credits the run with
    # a fold that did not happen -- and the refused body on hand carries six compartments,
    # so this is not a theoretical difference. It can also satisfy --min-folds, which is
    # the guard that exists to stop a run that never folded from passing vacuously.
    files = sorted(
        (f for f in glob.glob(os.path.join(args.captures, "*-fwd-body"))
         if exchange_of(f) >= args.since),
        key=exchange_of,
    )

    passes = []
    for f in files:
        found = compartments_in(f)
        if found:
            passes.append((exchange_of(f), session_of(f), found))

    failures = []
    checks = 0

    if len(passes) < args.min_folds:
        print(
            f"REFUSED: {len(passes)} pass(es) carried history, fewer than the "
            f"{args.min_folds} required; a run that did not fold satisfies every "
            "property here vacuously"
        )
        return 2

    highest = 0
    newest_by_session = {}
    for ex, session, found in passes:
        highest = max(highest, len(found))

        checks += 1
        if found != sorted(found):
            failures.append(f"ex{ex}: compartments out of order: {found}")

        checks += 1
        if len(set(found)) != len(found):
            failures.append(f"ex{ex}: duplicate compartment range in one block: {found}")

        checks += 1
        overlaps = [
            (found[i], found[i + 1])
            for i in range(len(found) - 1)
            if found[i][1] >= found[i + 1][0]
        ]
        if overlaps:
            failures.append(f"ex{ex}: compartments claim the same ordinals: {overlaps}")

        checks += 1
        covered = max(b for _, b in found)
        seen = newest_by_session.get(session, -1)
        if covered < seen:
            failures.append(
                f"ex{ex} (session {session[:8]}): coverage went BACKWARDS, newest "
                f"folded ordinal {covered} after {seen} -- history that was folded "
                "is no longer covered"
            )
        newest_by_session[session] = max(seen, covered)

    print(f"  passes carrying history: {len(passes)}")
    print(f"  sessions represented: {len(newest_by_session)}")
    print(f"  highest compartment count reached: {highest}")
    print(f"  newest ordinal covered, per session: "
          f"{dict(sorted((s[:8], v) for s, v in newest_by_session.items()))}")
    print(f"  compartment counts per pass: {[len(c) for _, _, c in passes]}")

    if args.min_compartments and highest < args.min_compartments:
        print(
            f"REFUSED: reached {highest} compartments, short of the "
            f"{args.min_compartments} this run was meant to exercise; the properties "
            "held but not in the regime being asked about"
        )
        return 2

    if failures:
        print(f"\n{len(failures)} of {checks} checks FAILED")
        for f in failures:
            print(f"  FAIL  {f}")
        return 1

    print(f"\nall {checks} checks passed across {len(passes)} folding passes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
