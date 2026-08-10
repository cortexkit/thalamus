#!/usr/bin/env python3
"""Assert that a summary request left no durable state behind.

Run inside the container after a drive. The invariant is that a request carrying the
harness's summary instruction never appears in the decision log, because every durable
effect the gateway has sits behind that log. A summary request is not a turn, and treating
it as one reissues message identities and folds our own projection into the summary.

How the request LEAVES is a separate question with two correct answers, and this checks
whichever applies rather than pinning one: forwarded byte-identical when the gateway is
not answering summaries itself, or not forwarded at all when it is. Requiring the first
unconditionally makes this stage fail by design the moment local answering is enabled,
which is what it did -- the earlier version reported no summary requests at all, because
it only considered requests that had been forwarded.

Each check reports what it examined, so a run that found nothing to check says so instead
of passing. A count of zero compactions is the answer to a different question than a
count of zero violations.
"""
import glob
import hashlib
import json
import os
import sys

CAPTURES = "/state/data/thalamus/aiproxy-dump"
DECISIONS = "/state/data/thalamus/aiproxy-state/decisions"

# The instruction the harness sends when it asks for a summary of the conversation. It is
# matched at the start of a block rather than anywhere in the body, so a conversation that
# happens to quote the instruction is not mistaken for one.
PROMPT = "CRITICAL: Respond with TEXT ONLY"


def digest(path):
    with open(path, "rb") as fh:
        return hashlib.sha256(fh.read()).hexdigest()[:16]


def is_compaction(request_path):
    try:
        with open(request_path) as fh:
            body = json.load(fh)
    except (OSError, ValueError):
        return False
    for message in reversed(body.get("messages") or []):
        if message.get("role") != "user":
            continue
        content = message.get("content")
        blocks = content if isinstance(content, list) else [{"type": "text", "text": content}]
        # Each block separately: the instruction arrives as its own block appended to a
        # message that already held something else, so a joined view can hide it.
        for block in blocks:
            if isinstance(block, dict) and str(block.get("text", "")).startswith(PROMPT):
                return True
        return False
    return False


def logged_exchanges():
    seen = set()
    for path in glob.glob(os.path.join(DECISIONS, "*")):
        with open(path) as fh:
            for line in fh:
                try:
                    seen.add(json.loads(line)["exchange_id"])
                except (ValueError, KeyError):
                    pass
    return seen


def main():
    failures = []
    compactions, ordinary = [], []

    for request in sorted(glob.glob(os.path.join(CAPTURES, "*-req-body"))):
        exchange = os.path.basename(request).split("-")[0]
        forwarded = os.path.join(CAPTURES, f"{exchange}-fwd-body")
        sent = os.path.exists(forwarded)
        if is_compaction(request):
            # Kept whether or not it was forwarded: an answered summary request has no
            # forwarded copy, and skipping it here is what made every compaction
            # invisible to this stage.
            compactions.append(
                (int(exchange), digest(request), digest(forwarded) if sent else None)
            )
        elif sent:
            ordinary.append((int(exchange), digest(request), digest(forwarded)))

    if not compactions:
        print("NO CHECKS RAN: no summary request in these captures")
        print("  drive a compaction before asserting anything about how one is handled")
        return 2

    logged = logged_exchanges()

    answered = 0
    for exchange, received, forwarded in compactions:
        if forwarded is None:
            # Answered here: the provider never saw it, so there is nothing to compare.
            # The durable-state check below still applies and is the point of the stage.
            answered += 1
        elif received != forwarded:
            failures.append(
                f"ex{exchange}: summary request was modified in flight "
                f"(received {received}, forwarded {forwarded})"
            )
        if exchange in logged:
            failures.append(f"ex{exchange}: summary request was recorded as a turn")

    passed_through = len(compactions) - answered
    print(f"PASS  {len(compactions)} summary request(s) left no durable state "
          f"({answered} answered here, {passed_through} forwarded unmodified)"
          if not failures else "FAIL")
    for f in failures:
        print(f"  {f}")

    # An ordinary turn that the gateway rewrote proves the comparison can tell the two
    # apart. Without it, every request being forwarded untouched would satisfy the checks
    # above just as well as the bypass does.
    rewritten = [o for o in ordinary if o[1] != o[2]]
    if not rewritten:
        print("NO CONTROL: no ordinary turn was rewritten in this run, so an unmodified")
        print("  forward is not evidence of anything specific to summary requests")
        return 2
    print(f"CONTROL  {len(rewritten)}/{len(ordinary)} ordinary turn(s) were rewritten")

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
