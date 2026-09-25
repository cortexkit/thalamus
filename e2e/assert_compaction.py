#!/usr/bin/env python3
"""Assert that a summary request was refused and left no durable state behind.

Run inside the container after a drive. Claude Code compacts through the Thalamus hook,
which cuts its history at Magic Context's fold boundary instead of asking the provider for
a summary, so a summary request reaching the gateway means a session is running without
the hook. The gateway refuses it with a retryable 503: the provider must receive nothing
(no forwarded copy exists), and the request must not appear in the decision log, because
every durable effect the gateway has sits behind that log.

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
            # Kept whether or not it was forwarded: a refused summary request has no
            # forwarded copy, and skipping it here would make every refusal invisible.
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

    for exchange, received, forwarded in compactions:
        if forwarded is not None:
            failures.append(
                f"ex{exchange}: summary request reached the provider "
                f"(received {received}, forwarded {forwarded}); it must be refused"
            )
        if exchange in logged:
            failures.append(f"ex{exchange}: summary request was recorded as a turn")

    print(f"PASS  {len(compactions)} summary request(s) refused, none forwarded, "
          f"none left durable state"
          if not failures else "FAIL")
    for f in failures:
        print(f"  {f}")

    # An ordinary turn that the gateway forwarded, rewritten, proves captures of forwarded
    # bodies are being written at all. Without it, a capture that records no forwards
    # would satisfy "nothing was forwarded" just as well as a refusal does.
    rewritten = [o for o in ordinary if o[1] != o[2]]
    if not rewritten:
        print("NO CONTROL: no ordinary turn was rewritten and forwarded in this run, so a")
        print("  missing forwarded copy is not evidence of anything specific to summary requests")
        return 2
    print(f"CONTROL  {len(rewritten)}/{len(ordinary)} ordinary turn(s) were rewritten")

    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
