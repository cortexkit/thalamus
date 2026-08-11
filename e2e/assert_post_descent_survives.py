#!/usr/bin/env python3
"""Drive a conversation PAST a compaction and check it keeps composing.

Run inside the container after the stack is up.

The gap this closes: every other stage stops at or near the compaction. The
seam defect found on production 2026-08-11 was invisible to all of them,
because it did not appear at the descent -- the descent was accepted, the
conversation ran healthy for thirteen to twenty-one passes, and only then did
every subsequent pass refuse. A check that stops when the descent is
acknowledged is looking at the one moment the defect agrees with it.

So this drives well past that window and asserts on what happens after. The
number of turns is the assertion here as much as any comparison: fewer than
about twenty-five post-descent passes and the run cannot see the class it
exists for, which is why it refuses rather than passes when it gets fewer.
"""
import argparse
import glob
import json
import os
import subprocess
import sys
import time

CAPTURES = "/state/data/thalamus/aiproxy-dump"
DECISIONS = "/state/data/thalamus/aiproxy-state/decisions"
PROMPT = "CRITICAL: Respond with TEXT ONLY"


def compaction_exchanges():
    """Exchanges whose newest AUTHORED message asks the summary question.

    Same rule as the gateway's own recogniser: the instruction must be the
    author's rather than quoted material, since this repository's source
    contains the instruction text and a turn that reads those files carries it
    inside a tool result.
    """
    found = []
    for path in sorted(glob.glob(f"{CAPTURES}/*-req-body")):
        try:
            with open(path) as handle:
                body = json.load(handle)
        except (OSError, ValueError):
            continue
        messages = body.get("messages")
        if not isinstance(messages, list) or not messages:
            continue
        authored = [m for m in messages if m.get("role") != "system"]
        if not authored or authored[-1].get("role") != "user":
            continue
        for block in authored[-1].get("content") or []:
            text = block.get("text") if isinstance(block, dict) else None
            if text and text.lstrip().startswith(PROMPT):
                found.append(int(os.path.basename(path).split("-")[0]))
                break
    return found


def decisions():
    """Every decision row, newest log only, keyed by exchange."""
    logs = sorted(glob.glob(f"{DECISIONS}/*.jsonl"), key=os.path.getmtime)
    rows = {}
    for path in logs[-1:]:
        with open(path) as handle:
            for line in handle:
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if row.get("exchange_id") is not None:
                    rows[row["exchange_id"]] = row
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--turns", type=int, default=30)
    parser.add_argument("--corpus", default="/corpus")
    parser.add_argument("--min-post-descent", type=int, default=25,
                        help="passes required after the compaction for the run to mean anything")
    args = parser.parse_args()

    before = set(compaction_exchanges())

    driver = subprocess.run(
        [sys.executable, "/e2e/drive.py", "--turns", str(args.turns),
         "--corpus", args.corpus],
        capture_output=True, text=True, cwd="/state/work", timeout=2400,
    )
    if driver.returncode != 0:
        print(f"REFUSED: the driver did not complete ({driver.returncode})")
        print((driver.stdout or driver.stderr)[-400:])
        return 2

    time.sleep(3)
    fresh = [e for e in compaction_exchanges() if e not in before]
    if not fresh:
        print("REFUSED: the session never compacted, so there is no descent to survive")
        print("  drive more turns, or check the fake provider's usage inflation")
        return 2

    first = min(fresh)
    rows = decisions()
    after = {e: r for e, r in rows.items() if e > first}

    print(f"  compaction at ex{first}, passes after it: {len(after)}")

    # The window is the whole point. A run that compacts on its last turn
    # satisfies every assertion below by having nothing to check, and that is
    # exactly the shape the production defect hid behind.
    if len(after) < args.min_post_descent:
        print(f"REFUSED: only {len(after)} passes after the compaction, need "
              f"{args.min_post_descent}")
        print("  the defect class this exists for appears 13-21 passes in, so a")
        print("  shorter window cannot distinguish healthy from not-yet-broken")
        return 2

    failures = []
    fenced = {e: r for e, r in after.items() if r.get("outcome") != "rewritten"}
    for exchange, row in sorted(fenced.items()):
        failures.append(f"ex{exchange} {row.get('outcome')}: {(row.get('reason') or '')[:110]}")

    # A positive control on the same rows: without it, a decision log that
    # silently stopped being written would satisfy the check above by holding
    # no failures at all.
    rewritten = sum(1 for r in after.values() if r.get("outcome") == "rewritten")
    print(f"  CONTROL  {rewritten}/{len(after)} post-compaction passes composed")
    if rewritten == 0:
        print("REFUSED: no pass after the compaction composed, so the rows prove nothing")
        return 2

    for failure in failures:
        print(f"FAIL: {failure}")
    if failures:
        return 1

    print(f"PASS: {len(after)} passes after a compaction, none fenced")
    return 0


if __name__ == "__main__":
    sys.exit(main())
