#!/usr/bin/env python3
"""Check that a reduction applies correctly in a session that has folded many times.

Reductions and compartment accumulation have each been driven on their own. This drives
them together, which is the case neither covers: a drop names a tag, a tag names a block,
and in a long session most blocks have been folded away into compartments. Whether a drop
lands correctly once the history behind it has been summarised several times over is not
answered by a run where the conversation folded once.

Refuses rather than passes when the run does not reach that state. Two ways it can fail
to: too few compartments to be the regime in question, or a drop that never applied
within the run. A drop still held inside the protection window is behaving correctly, but
a run that ends there has not observed an application, and reporting it as a pass would
claim exactly what was not seen.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from assert_compartments import compartments_in, exchange_of, session_of  # noqa: E402

CONTROL = os.environ.get("FAKE_CONTROL", "/state/fake/control.json")
FORWARDED = "/state/data/thalamus/aiproxy-dump"
PLACEHOLDER = "[dropped "
TAG = re.compile("\u00a7(\\d+)\u00a7")
# How many of the newest tags are held back from reduction. Mirrored from the consumer's
# behaviour to explain a run that cannot reach its subject; if the two ever disagree this
# only weakens an explanation, never a verdict.
PROTECTED_NEWEST = 20


def drive(turns, corpus, continuing):
    """Drive turns, starting the conversation or continuing the one already there.

    Run from the directory the harness keeps its session in, because continuing means
    resuming what is there: from anywhere else each batch starts a new conversation, the
    totals still climb, and nothing accumulates.

    The first batch must NOT continue. There is nothing to resume in a fresh stack, and
    asking anyway fails every turn -- which reads as the stack being down rather than as
    the run being asked for something impossible.
    """
    argv = [sys.executable, "/e2e/drive.py", "--turns", str(turns), "--corpus", corpus]
    if continuing:
        argv.append("--continue-session")
    return subprocess.run(argv, capture_output=True, text=True, cwd="/state/work")


def arm(drop, turn):
    os.makedirs(os.path.dirname(CONTROL), exist_ok=True)
    with open(CONTROL, "w") as handle:
        json.dump({"reduce_drop": drop, "reduce_turn": turn}, handle)


def disarm():
    if os.path.exists(CONTROL):
        os.remove(CONTROL)


def forwarded_paths(since):
    """Forwarded request bodies from this run, newest last."""
    import glob

    paths = sorted(glob.glob(os.path.join(FORWARDED, "*-fwd-body*")))
    return [p for p in paths if exchange_of(p) >= since]


def placeholder_passes(paths):
    """Paths whose forwarded MESSAGES carry an applied drop.

    Scanned inside the messages only, never across the whole body. The guidance the
    request carries names this very marker while instructing the model not to emit it, so
    a search over the raw bytes matches that description and reports a reduction on the
    first pass that carries guidance -- long before any drop was called. The definition of
    a thing travels in the same payload as its uses, so the search has to be narrowed to
    where a real one can appear.
    """
    found = []
    for path in paths:
        try:
            with open(path, encoding="utf-8", errors="replace") as handle:
                body = json.load(handle)
        except (OSError, ValueError):
            continue
        for message in body.get("messages") or []:
            content = message.get("content")
            blocks = content if isinstance(content, list) else [{"text": content}]
            texts = [
                b.get("text") or "" for b in blocks if isinstance(b, dict)
            ] + ([content] if isinstance(content, str) else [])
            if any(PLACEHOLDER in t for t in texts if isinstance(t, str)):
                found.append(path)
                break
    return found


def live_tags(path):
    """Tag numbers present in a forwarded body's messages, in order."""
    try:
        with open(path, encoding="utf-8", errors="replace") as handle:
            body = json.load(handle)
    except (OSError, ValueError):
        return []
    found = []
    for message in body.get("messages") or []:
        content = message.get("content")
        blocks = content if isinstance(content, list) else [{"text": content}]
        for block in blocks:
            text = (block.get("text") if isinstance(block, dict) else None) or ""
            found.extend(int(n) for n in TAG.findall(text))
    return sorted(set(found))


def newest_exchange():
    import glob

    paths = glob.glob(os.path.join(FORWARDED, "*-fwd-body*"))
    return max((exchange_of(p) for p in paths), default=-1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--corpus", default="/corpus")
    ap.add_argument("--warmup-rounds", type=int, default=4)
    ap.add_argument("--turns", type=int, default=10)
    ap.add_argument("--settle-rounds", type=int, default=3)
    ap.add_argument(
        "--idle-secs",
        type=int,
        default=0,
        help="idle this long before settling, so a later pass is already changing bytes "
        "and a held drop can ride it rather than waiting for a fold to coincide",
    )
    ap.add_argument(
        "--min-compartments",
        type=int,
        default=10,
        help="fewest compartments that count as the regime this exists to test",
    )
    args = ap.parse_args()

    since = newest_exchange() + 1

    # History first. Arming a reduction before the conversation has folded repeatedly
    # would drive the case that is already covered elsewhere.
    for round_index in range(args.warmup_rounds):
        result = drive(args.turns, args.corpus, continuing=round_index > 0)
        if result.returncode != 0:
            # Carrying the drive's own words, since "the warmup failed" alone sends the
            # next reader to the stack when the answer is usually in this line.
            print(f"REFUSED: the warmup drive failed\n{result.stdout.strip()[-400:]}")
            return 2

    # A pass with no folded history reads as None rather than an empty list, and the two
    # mean different things: nothing to fold yet, versus a fold carrying nothing.
    paths = forwarded_paths(since)
    reached = max((len(compartments_in(p) or ()) for p in paths), default=0)
    if reached < args.min_compartments:
        print(
            f"REFUSED: only {reached} compartments accumulated, short of "
            f"{args.min_compartments}; this run is not the case being tested"
        )
        return 2
    print(f"  compartments before the reduction: {reached}")

    # The tag is read from the wire rather than fixed in advance. In a session this long
    # the early tags name content that was folded into a compartment many turns ago, so a
    # drop against one asks to remove something already gone: it is delivered, resolved,
    # and correctly changes nothing. A run built that way observes no application however
    # long it drives, and the absence looks like the protection window holding.
    newest = forwarded_paths(since)[-1]
    live = live_tags(newest)
    if not live:
        print("REFUSED: no tags on the wire, so there is nothing a drop could name")
        return 2
    target = str(live[0])
    print(f"  live tags: {live[:8]}{' ...' if len(live) > 8 else ''}, dropping {target}")
    arm(target, turn=0)
    called = drive(args.turns, args.corpus, continuing=True)
    disarm()
    if called.returncode != 0:
        print(f"REFUSED: the drive carrying the reduction failed\n{called.stdout.strip()[-400:]}")
        return 2

    # Driven on past the call, because a drop is held while its target is inside the
    # protection window and only applies once ordinary turns have pushed it out.
    #
    # An idle gap first, when asked for. A held drop applies on a pass that is already
    # changing the request's bytes rather than causing a change of its own, and an idle
    # gap past the cache lifetime produces one of those without needing a fold to land at
    # the right moment. Without it a run can drive many turns and observe nothing, which
    # is the protection working and not an answer to the question being asked.
    if args.idle_secs:
        print(f"  idling {args.idle_secs}s so a pass is already changing bytes")
        time.sleep(args.idle_secs)

    for _ in range(args.settle_rounds):
        result = drive(args.turns, args.corpus, continuing=True)
        if result.returncode != 0:
            print(f"REFUSED: a settle drive failed\n{result.stdout.strip()[-400:]}")
            return 2

    paths = forwarded_paths(since)
    applied = placeholder_passes(paths)
    if not applied:
        remaining = live_tags(paths[-1])
        print(
            "REFUSED: the drop never applied. Nothing was observed, so this run cannot "
            "say how a reduction behaves here."
        )
        if len(remaining) <= PROTECTED_NEWEST:
            # Not a shortfall in the run. Folding has already reclaimed everything but a
            # short tail, and the newest entries are protected from reduction, so with a
            # tail this short every candidate is protected and no drop can apply however
            # long the run continues. Driving further cannot reach the subject.
            print(
                f"    Only {len(remaining)} tags are live and the newest "
                f"{PROTECTED_NEWEST} are protected, so every candidate is protected. "
                f"This session folds hard enough that reduction has nothing left to "
                f"reclaim; the case needs a session whose live tail outgrows the "
                f"protected window, not more turns"
            )
        else:
            print("    Its target may still be protected; drive more settle rounds")
        return 2

    first_applied = exchange_of(applied[0])
    after = [p for p in paths if exchange_of(p) >= first_applied]
    print(f"  drop applied from exchange {first_applied}, across {len(after)} later passes")

    # The compartments have to survive the reduction. A drop removes a message from the
    # forwarded array, and the summarised history around it must be unchanged by that:
    # ranges still ordered, none repeated, none claiming an ordinal another already holds.
    failures = []
    checks = 0
    for path in after:
        found = compartments_in(path)
        if not found:
            continue
        checks += 1
        seen = set()
        last_end = -1
        for start, end in found:
            if start > end:
                failures.append(f"{os.path.basename(path)}: reversed range {start}-{end}")
            if (start, end) in seen:
                failures.append(f"{os.path.basename(path)}: repeated range {start}-{end}")
            seen.add((start, end))
            if start <= last_end:
                failures.append(
                    f"{os.path.basename(path)}: range {start}-{end} overlaps the one before"
                )
            last_end = end

    if not checks:
        print("REFUSED: no pass after the drop carried folded history, so nothing was checked")
        return 2

    if failures:
        print(f"FAIL: the reduction disturbed the folded history ({len(failures)})")
        for line in failures[:10]:
            print(f"    {line}")
        return 1

    print(f"  compartments after the reduction: {len(compartments_in(after[-1]) or ())}")
    print(f"\nall {checks} checks passed: the drop applied and left the folded history intact")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
