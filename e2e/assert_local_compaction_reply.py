#!/usr/bin/env python3
"""Check that the harness accepts a summary this gateway writes itself.

When a conversation reaches the size the harness enforces on itself, it asks for a
summary and replaces its whole local history with the answer. That request can be
forwarded, in which case the provider writes a real summary and bills for reading the
entire conversation to do it -- while this gateway separately supplies the same history
from its own store. Two accounts of one conversation, one of them paid for twice.

Answering it here instead removes the duplicate. The risk is narrow and total: the
harness parses the reply with the same reader it uses for real replies, strips tags from
it, and stores what survives as the ENTIRE prior conversation. A reply it cannot read
leaves it unable to compact at all, which is a hard stop rather than a degrade -- so the
question this answers is whether a real harness, not a fixture, accepts it.

Exit 0 passes, 1 fails, 2 refuses to answer.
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


def compaction_requests():
    """Request bodies that ask the harness's summary question.

    Keyed on the instruction text rather than on a counter, because the counter says a
    request was recognised and this needs to know one was SENT.

    Three conditions, and the last two exist because searching for the instruction
    anywhere finds it in ordinary turns: this repository's own source quotes it, so a
    turn where the model READS one of those files carries it inside a tool result. Such a
    request is a normal turn that the gateway is right to forward, and counting it as a
    compaction reports the gateway forwarding summaries it never saw.

    So the instruction must be the AUTHOR's, not quoted material: on the newest authored
    message (trailing system reminders skipped, since the harness appends them after),
    from a user, and at the START of its block rather than anywhere within it.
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
            if text and text.lstrip().startswith("CRITICAL: Respond with TEXT ONLY"):
                found.append(os.path.basename(path).split("-")[0])
                break
    return found


def forwarded_exists(exchange):
    """Whether the gateway sent that exchange upstream.

    This is the discriminator between answering and forwarding: an answered request is
    never sent, so it has a request body and no forwarded one.
    """
    return os.path.exists(f"{CAPTURES}/{exchange}-fwd-body")


def stored_summary():
    """The prior conversation as the harness stored it, from the newest request."""
    bodies = sorted(glob.glob(f"{CAPTURES}/*-req-body"), key=os.path.getmtime)
    for path in reversed(bodies):
        try:
            with open(path) as handle:
                messages = json.load(handle).get("messages") or []
        except (OSError, ValueError):
            continue
        for message in messages[:6]:
            for block in message.get("content") or []:
                text = block.get("text") if isinstance(block, dict) else None
                if text and "continued from a previous conversation" in text:
                    return os.path.basename(path), text
    return None, None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--turns", type=int, default=14)
    parser.add_argument("--corpus", default="/corpus")
    args = parser.parse_args()

    before = set(compaction_requests())

    # Reuse a compaction an earlier stage already produced rather than driving for one.
    #
    # Driving to a compaction is the expensive part of this check, and the suite already
    # pays it: an earlier stage drives one and the captures persist for the whole run. A
    # second drive bought nothing the first had not already produced and pushed the suite
    # past its time budget, which fails every stage after it including this one.
    #
    # Correctness is unaffected because the property is read from the captures rather than
    # from the act of driving. If no compaction is on disk, the drive below still runs.
    existing = before
    if existing:
        print(f"  reusing {len(existing)} compaction(s) already on disk, no drive needed")

    # One invocation drives all the turns into a single session, so there is nothing to
    # continue: --continue-session chains SEPARATE invocations, and asking to continue
    # when no session exists fails before a turn is sent.
    driver = subprocess.run(
        [sys.executable, "/e2e/drive.py", "--turns", str(args.turns),
         "--corpus", args.corpus],
        capture_output=True, text=True, cwd="/state/work", timeout=1500,
    ) if not existing else None
    if driver is not None and driver.returncode != 0:
        print(f"REFUSED: the driver did not complete ({driver.returncode})")
        print((driver.stdout or driver.stderr)[-400:])
        return 2

    time.sleep(3)
    after = compaction_requests()
    # What this run is about: the compactions it produced, or the ones it inherited when
    # it reused an earlier stage's. Selecting only NEW ones would leave the reuse path
    # with an empty subject and refuse a run that has exactly what it needs.
    subject = [e for e in after if e not in before] or sorted(existing)
    print(f"  compaction requests under test: {len(subject)}")

    # Without one, nothing here is about anything. A run that simply did not compact
    # would otherwise satisfy every assertion below by having no counterexample.
    if not subject:
        print(
            "REFUSED: the session never compacted, so this run cannot say whether a "
            "locally written summary is accepted; drive more turns"
        )
        return 2

    failures = []
    for exchange in subject:
        if forwarded_exists(exchange):
            failures.append(
                f"exchange {exchange} was forwarded upstream, so the provider wrote the "
                "summary and was billed for reading the conversation to do it"
            )
        else:
            print(f"  exchange {exchange}: answered here, never sent upstream")

    name, summary = stored_summary()
    if summary is None:
        failures.append(
            "no request carries a stored prior conversation, so the harness did not "
            "accept any summary it was given"
        )
    else:
        print(f"  the harness stored its prior conversation, seen in {name} ({len(summary)}B)")
        # The substance of OUR reply, after the harness strips the tags from it. Its
        # presence is what separates an accepted local reply from a provider-written one.
        if "preserved" not in summary:
            failures.append(
                "the stored conversation is not the reply this gateway wrote; the "
                "harness either refused it or summarised elsewhere"
            )
        if "<summary>" in summary:
            failures.append("the tags survived into stored history and reach the model")

    for failure in failures:
        print(f"FAIL: {failure}")
    if failures:
        return 1
    print("PASS: the harness accepted a summary written here and carried it forward")
    return 0


if __name__ == "__main__":
    sys.exit(main())
