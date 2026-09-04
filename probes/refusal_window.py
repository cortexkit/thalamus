#!/usr/bin/env python3
"""Catch a transform outage on a live gateway and report whether the fence held.

The gateway refuses a turn it cannot manage rather than forwarding the harness's
own unreduced history. That path is covered offline, where the fault is induced
on demand. On a live deployment it can only be observed while the compaction
module is genuinely down, which is a window measured in seconds and not ours to
open.

START IT BEFORE THE PROCESS EXITS, not when told that it has. A signal announcing
an outage races the outage, so arriving on it means meeting whatever is left rather
than the whole of it: the first attempt began ninety seconds after the notice and
found nothing, and the second arrived a second and a half before recovery and
measured only that second and a half. Peers here pre-announce roughly a minute
ahead, and that warning is the usable trigger.

WHAT MAKES THE ANSWER TRUSTWORTHY: a run that never reaches the outage looks
exactly like a run where the fence held. Both are silence. Every probe returns
the same status either way, so the transcript alone cannot tell them apart, and
the flattering reading is available for free.

The counters are what separate them, and this refuses to call a run a pass
unless they moved. A run that saw no outage exits 2 and says so, because
reporting it as a pass would certify the one thing it did not observe.
"""

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

CONN = "~/.local/share/cortexkit/run/subc-connection.json"
QUERY = "./target/release/examples/subc-query"


def log_path_and_size(conn):
    """Locate the per-turn decision log and note how far it has been written.

    Reading from this offset afterwards isolates the turns this run drove from
    everything the gateway did before it.
    """
    try:
        out = subprocess.run(
            [QUERY, conn, "management", "thalamus", '{"method":"proxy.status"}'],
            capture_output=True, text=True, timeout=30,
        )
        path = json.loads(out.stdout).get("decision_log_path")
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError, AttributeError):
        return None, 0
    if not path:
        return None, 0
    try:
        with open(path, "rb") as handle:
            handle.seek(0, 2)
            return path, handle.tell()
    except OSError:
        return path, 0


def turns_since(path, offset):
    """Read the turns recorded after the offset, newest run only.

    A log that shrank was rotated, so the offset means nothing and the whole
    file is read instead of a fragment of a record.
    """
    if not path:
        return []
    try:
        with open(path, "rb") as handle:
            handle.seek(0, 2)
            if handle.tell() < offset:
                offset = 0
            handle.seek(offset)
            body = handle.read().decode("utf-8", "ignore")
    except OSError:
        return []
    rows = []
    for line in body.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


# The status surface nests some counters under "transform" and keeps others at the top
# level, so a reader that knows only one location returns a plausible zero for anything
# in the other. Zero is the value these counters spend most of their life at, which is
# what hides the miss: the number reads as a quiet gateway rather than as a lookup that
# failed. Both locations are searched, and a name found in neither is an error.
STATUS_BLOCKS = ("transform", None)

DEFAULT_COUNTERS = ("rewritten", "unavailable", "raw_only_fence", "refusals")


def counters(conn, names=DEFAULT_COUNTERS):
    """Read the gateway's own tally of what it did with each turn.

    Returns None rather than zeros when the read fails, so a gateway that cannot
    be reached is never mistaken for one that did nothing. A requested name the
    surface does not carry is also None, for the same reason: a renamed counter
    must not read as activity that did not happen.
    """
    try:
        out = subprocess.run(
            [QUERY, conn, "management", "thalamus", '{"method":"proxy.status"}'],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    try:
        parsed = json.loads(out.stdout)
    except json.JSONDecodeError:
        return None
    found = {}
    for name in names:
        for block in STATUS_BLOCKS:
            scope = parsed if block is None else parsed.get(block)
            if isinstance(scope, dict) and name in scope:
                found[name] = scope.get(name) or 0
                break
        else:
            print(f"  status surface carries no counter named {name!r}", file=sys.stderr)
            return None
    return found


def probe(port, index):
    """Send one turn-shaped request and return its status code.

    A distinct session per probe keeps these from accumulating into one fake
    conversation in the durable store.
    """
    body = json.dumps({
        "model": "claude-sonnet-5",
        "max_tokens": 1,
        "system": [{"type": "text", "text": "Primary working directory: /tmp/probe"}],
        "messages": [
            {"role": "user", "content": "hi"},
            {"role": "assistant", "content": "ok"},
            {"role": "user", "content": "again"},
        ],
    }).encode()
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/v1/messages",
        data=body,
        headers={
            "content-type": "application/json",
            "x-api-key": "window-probe",
            "anthropic-version": "2023-06-01",
            "x-claude-code-session-id": f"window-{int(time.time())}-{index}",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=8) as response:
            return response.status
    except urllib.error.HTTPError as err:
        return err.code
    except (urllib.error.URLError, OSError):
        return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8378)
    parser.add_argument("--conn", default=CONN)
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()

    conn = subprocess.run(["bash", "-c", f"echo {args.conn}"],
                          capture_output=True, text=True).stdout.strip()

    before = counters(conn)
    if before is None:
        print("cannot measure: the gateway did not answer a status read")
        return 2
    log, offset = log_path_and_size(conn)

    print(f"watching :{args.port} for {args.seconds}s, probing every {args.interval}s")
    seen = {}
    deadline = time.time() + args.seconds
    index = 0
    while time.time() < deadline:
        index += 1
        code = probe(args.port, index)
        seen[code] = seen.get(code, 0) + 1
        if code == 503:
            print(f"  {time.strftime('%H:%M:%S')} probe {index} -> 503 (refused)")
        time.sleep(args.interval)

    after = counters(conn)
    if after is None:
        print("cannot measure: the gateway stopped answering status reads")
        return 2

    moved = {k: after[k] - before[k] for k in after}
    print("\nprobe results: " + ", ".join(f"{c}x{n}" for c, n in sorted(seen.items())))
    print("counter movement: " + ", ".join(f"{k} +{v}" for k, v in moved.items()))

    outage = moved["unavailable"] + moved["raw_only_fence"]
    refused = seen.get(503, 0)

    # A peer that restarts cleanly is not unreachable from here: the route holds the
    # call across the swap and it completes on the far side. That turn is recorded as
    # an ordinary success and moves no counter, so the counters alone cannot tell a
    # window that was ridden through from one that never happened. The turn's own
    # duration can: a transform runs in single-digit milliseconds, and one that waited
    # seconds was waiting for something.
    #
    # Report the two outcomes separately. A refused turn and a served one are different
    # populations, and pooling them hides the thing worth knowing: one run here was 84
    # successes at single-digit milliseconds and 21 refusals at a uniform 3.1 seconds,
    # which pools to a 4ms median and looks like nothing happened.
    rows = list(turns_since(log, offset))
    waits = sorted(r.get("wall_ms", 0) for r in rows if r.get("outcome") == "rewritten")
    refused = [r for r in rows if r.get("outcome") != "rewritten"]
    refusal_waits = sorted(r.get("wall_ms", 0) for r in refused)

    # The gateway records WHY it refused, so the mechanism is read rather than inferred.
    # Duration alone cannot distinguish a call that was never sent from one sent and
    # failed fast: both are quick. This field says which, and it sits in the same rows
    # the durations come from.
    reasons = {}
    for row in refused:
        stated = row.get("reason") or "(no reason recorded)"
        reasons[stated] = reasons.get(stated, 0) + 1
    slowest = waits[-1] if waits else 0
    typical = waits[len(waits) // 2] if waits else 0
    if waits:
        print(f"transformed turns: median {typical}ms, slowest {slowest}ms, n={len(waits)}")
    if refusal_waits:
        mid = refusal_waits[len(refusal_waits) // 2]
        span = f"{refusal_waits[0]}-{refusal_waits[-1]}ms"
        print(f"refused turns:     median {mid}ms, range {span}, n={len(refusal_waits)}")

    if outage == 0 and refused == 0 and slowest >= 500:
        print(f"\nABSORBED: {moved['rewritten']} turns transformed, the slowest after")
        print(f"waiting {slowest}ms against a {typical}ms median.")
        print("The outage happened and the gateway rode through it, so the fence was")
        print("never reached because there was nothing to refuse. That is a result")
        print("about the peer's restart, not about the fence.")
        if waits and waits[-1] == slowest and len(waits) > 1 and waits[-2] < 500:
            print("\nREAD THE WAIT AS A LOWER BOUND, NOT A COST. Only one turn was")
            print("delayed, so this run met the outage rather than spanning it, and")
            print("the wait measures the part that was left. Starting before the")
            print("process exits is what measures the whole of it.")
        return 3

    if outage == 0 and refused == 0:
        print(f"\nMISSED THE WINDOW: {moved['rewritten']} turns all transformed normally,")
        print(f"none of them delayed (slowest {slowest}ms).")
        print("The fence was never reached, so this run says nothing about it.")
        print("A clean transcript here is not the fence holding, only the outage")
        print("never arriving. Fire again with a probe already running.")
        return 2

    if refused > 0 and outage == 0:
        print("\nANOMALY: turns were refused but no fence counter moved.")
        print("Either the refusal came from somewhere else or a counter is not wired.")
        return 1

    if outage > 0 and refused == 0:
        print("\nANOMALY: the transform was unavailable but no turn was refused.")
        print("That is the failure this fence exists to prevent: an unmanaged turn")
        print("reaching the provider carrying the harness's own unreduced history.")
        return 1

    print(f"\nCAUGHT IT: {refused} turns refused while the transform was down,")
    print(f"and {moved['rewritten']} transformed either side of the window.")
    print("Refused rather than forwarded, on the live deployment.")

    # Two separate things: what each refusal cost a live session, and why it happened.
    # The reason is the gateway's own account of the cause. The duration is independent
    # of it, and is what distinguishes a fixed cost from turns queuing for the whole
    # outage before being refused, which the reason text does not say either way.
    if refusal_waits:
        mid = refusal_waits[len(refusal_waits) // 2]
        spread = refusal_waits[-1] - refusal_waits[0]

        print("\nWhy the gateway refused, as it recorded it:")
        for stated, count in sorted(reasons.items(), key=lambda kv: -kv[1]):
            print(f"  {count:>4}x  {stated}")

        print(f"\nEach refusal cost about {mid}ms.")
        if mid < 30_000:
            print("That is far below the transform budget, so a live session is refused")
            print("quickly and the harness retries through the window rather than")
            print("waiting out the outage on every turn.")
        else:
            print("That is near the transform budget, so turns queued for the outage")
            print("before being refused. A live session pays that per turn, which is")
            print("the expensive shape.")
        if spread < max(mid // 10, 1):
            print(f"The {spread}ms spread across {len(refusal_waits)} of them is a fixed")
            print("cost rather than a queue, which is the same reading from a second")
            print("direction and independent of the reason above.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
