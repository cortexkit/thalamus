#!/usr/bin/env python3
"""Watch a live session and report cache busts as they happen.

    probes/cache_watch.py                      # watch, print each bust as it lands
    probes/cache_watch.py --quiet-for 300      # also report when a session goes quiet
    probes/cache_watch.py --once               # report the current state and exit

Written so nobody has to sit on a dashboard. It tails the capture directory, reads each
response's cache figures as it appears, and prints a line the moment a pass reads back
less than it should. Every bust is classified the same way `cache_bust.py explain` does,
so the report says which lane rewrote the prefix rather than only that something did.

WHAT IT DELIBERATELY DOES NOT DO: judge whether a bust was allowed. A fold rewrites the
prefix on purpose and pays for itself; a reclaim lane may or may not have been entitled to
on that pass. Reporting a red line for both would be the same error the explain path
already made once -- naming what happened and calling it a verdict. Folds are reported as
expected, everything else as worth reading, and the entitlement question stays with the
person who knows the lane rules.

Exit codes: 0 clean, 1 busts seen, 2 could not measure.
"""
import argparse
import glob
import gzip
import json
import os
import sys
import time
import zlib

DEFAULT_CAPTURES = os.path.expanduser(
    "~/.local/share/cortexkit/thalamus/aiproxy-dump")

# Continuation passes sit at 98-100%, so anything materially below has re-read a region
# it could have reused. The exact figure is not load-bearing.
BUST_BELOW_PCT = 90.0


def decode(path):
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except OSError:
        return ""
    if not raw:
        return ""
    for attempt in (gzip.decompress,
                    lambda b: zlib.decompress(b, -zlib.MAX_WBITS),
                    zlib.decompress,
                    lambda b: b):
        try:
            return attempt(raw).decode("utf-8", "ignore")
        except Exception:
            continue
    return ""


def usage_of(captures, exchange):
    """Cache figures from message_start.

    Anthropic repeats the same cache figures in message_delta, so a reader that takes
    every usage-bearing event counts each request twice. Only the first is read.
    """
    text = decode(os.path.join(captures, f"{exchange}-resp-body"))
    for line in text.splitlines():
        if not line.startswith("data: ") or '"message_start"' not in line:
            continue
        try:
            usage = json.loads(line[6:])["message"]["usage"]
        except Exception:
            return None
        read = usage.get("cache_read_input_tokens") or 0
        created = usage.get("cache_creation_input_tokens") or 0
        total = read + created
        if not total:
            return None
        return {"read": read, "created": created, "pct": 100.0 * read / total}
    return None


def body(captures, exchange):
    path = os.path.join(captures, f"{exchange}-fwd-body")
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except OSError:
        return None, None
    if not raw:
        return None, None
    try:
        return raw, json.loads(raw)
    except ValueError:
        return raw, None


def m0_shape(parsed):
    messages = parsed.get("messages") or []
    if not messages:
        return {"bytes": 0, "compartments": 0}
    content = messages[0].get("content")
    text = ""
    if isinstance(content, list) and content:
        text = content[0].get("text") or ""
    elif isinstance(content, str):
        text = content
    return {
        "bytes": len(text),
        "compartments": text.count("\n## "),
        "messages": len(messages),
    }


def classify(captures, previous, exchange):
    """Why this pass re-read, judged against its predecessor.

    Returns (label, detail). The label separates a fold -- which rewrites the prefix to
    buy a smaller conversation -- from an in-place rewrite, which did not shrink anything
    and therefore spent the cache for something else.
    """
    if previous is None:
        return "no predecessor", "first pass on record, a cold cache is expected"

    older_raw, older = body(captures, previous)
    newer_raw, newer = body(captures, exchange)
    if older is None or newer is None:
        return "unmeasurable", "a forwarded body is missing or unparseable"

    # A side request -- the harness naming a conversation or checking a quota -- carries
    # one message, and its first message differs entirely from the one a real turn opens
    # with. Compared against a real turn the whole cached prefix appears to have been
    # rewritten, so it would be announced as the largest fold on record, and the next real
    # turn as a second fold changing it back.
    for parsed, which in ((older, "predecessor"), (newer, "this pass")):
        if len(parsed.get("messages") or []) < 2:
            return "side request", (f"{which} is a single-message harness call, not a turn; "
                                    "a cold cache here costs nothing and means nothing")

    before, after = m0_shape(older), m0_shape(newer)
    if after["compartments"] > before["compartments"] or after["bytes"] != before["bytes"]:
        return "fold", (f"history moved into m0 ({before['compartments']} -> "
                        f"{after['compartments']} compartments); expected, self-paying")

    window = 400
    limit = min(len(older_raw), len(newer_raw))
    at = next((i for i in range(limit) if older_raw[i] != newer_raw[i]), limit)
    near = newer_raw[max(0, at - window):at + window]
    if b'"reduced":true' in near or b'"reduced": true' in near:
        return "supersession", "a tool input was replaced by its summary shell"
    if b"[dropped" in near:
        return "agent drop", "a ctx_reduce member landed"
    if after["messages"] < before["messages"]:
        return "array shrank", "messages left without a new compartment"
    return "unexplained", f"diverges at byte {at} with m0 unchanged"


def known_exchanges(captures):
    found = set()
    for path in glob.glob(os.path.join(captures, "*-resp-body")):
        found.add(os.path.basename(path).split("-")[0])
    return found


def report(captures, previous, exchange, usage):
    label, detail = classify(captures, previous, exchange)
    stamp = time.strftime("%H:%M:%S")
    marker = "expected" if label == "fold" else "LOOK"
    print(f"{stamp}  ex{exchange}  {usage['pct']:5.1f}%  "
          f"created={usage['created']:>6}  [{marker}] {label}: {detail}",
          flush=True)
    return label


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--captures", default=DEFAULT_CAPTURES)
    parser.add_argument("--interval", type=float, default=3.0,
                        help="seconds between checks")
    parser.add_argument("--quiet-for", type=float, default=0,
                        help="report when no pass arrives for this many seconds (0 = never)")
    parser.add_argument("--once", action="store_true",
                        help="report the most recent pass and exit")
    args = parser.parse_args()

    if not os.path.isdir(args.captures):
        print(f"NO SUCH DIRECTORY: {args.captures}")
        print("  a watch over a directory that does not exist reports silence forever,")
        print("  which is indistinguishable from a healthy session")
        return 2

    seen = known_exchanges(args.captures)
    ordered = sorted(seen, key=lambda e: int(e) if e.isdigit() else 0)
    previous = ordered[-1] if ordered else None

    if args.once:
        if previous is None:
            print("NOTHING TO REPORT: no responses captured yet")
            return 2
        usage = usage_of(args.captures, previous)
        if usage is None:
            print(f"ex{previous}: no usage recorded")
            return 2
        # Only a bust gets classified. Running the classifier over a healthy pass finds
        # the trailing bytes the turn appended and reports them as an unexplained
        # divergence, which reads as a finding and is just the conversation growing.
        if usage["pct"] >= BUST_BELOW_PCT:
            print(f"ex{previous}: {usage['pct']:.1f}% cached, "
                  f"created={usage['created']} — not a bust")
            return 0
        earlier = ordered[-2] if len(ordered) > 1 else None
        report(args.captures, earlier, previous, usage)
        return 1

    print(f"watching {args.captures}")
    print(f"  reporting passes below {BUST_BELOW_PCT}% cached; ctrl-c to stop",
          flush=True)

    busts = 0
    last_seen_at = time.time()
    announced_quiet = False

    try:
        while True:
            time.sleep(args.interval)
            current = known_exchanges(args.captures)
            fresh = sorted(current - seen, key=lambda e: int(e) if e.isdigit() else 0)
            seen = current

            if fresh:
                last_seen_at = time.time()
                announced_quiet = False

            for exchange in fresh:
                usage = usage_of(args.captures, exchange)
                if usage is None:
                    # A response still being written has no usage yet. Leaving it out of
                    # `seen` would re-check it next tick, so it is simply skipped: a pass
                    # whose figures never appear is not a bust, it is unmeasured.
                    previous = exchange
                    continue
                if usage["pct"] < BUST_BELOW_PCT:
                    busts += 1
                    report(args.captures, previous, exchange, usage)
                previous = exchange

            if args.quiet_for and not announced_quiet:
                idle = time.time() - last_seen_at
                if idle >= args.quiet_for:
                    print(f"{time.strftime('%H:%M:%S')}  no pass for {idle:.0f}s "
                          f"— the session is idle or stopped", flush=True)
                    announced_quiet = True
    except KeyboardInterrupt:
        print(f"\nstopped. {busts} bust(s) seen while watching.")
        return 1 if busts else 0


if __name__ == "__main__":
    sys.exit(main())
