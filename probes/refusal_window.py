#!/usr/bin/env python3
"""Catch a transform outage on a live gateway and report whether the fence held.

The gateway refuses a turn it cannot manage rather than forwarding the harness's
own unreduced history. That path is covered offline, where the fault is induced
on demand. On a live deployment it can only be observed while the compaction
module is genuinely down, which is a window measured in seconds and not ours to
open.

So this exists to be fired the instant a peer says their module is down, with no
composing under time pressure. That delay is what cost the last attempt: probing
began around ninety seconds after the notice and the window had already closed.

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


def counters(conn):
    """Read the gateway's own tally of what it did with each turn.

    Returns None rather than zeros when the read fails, so a gateway that cannot
    be reached is never mistaken for one that did nothing.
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
    block = parsed.get("transform")
    if not isinstance(block, dict):
        return None
    return {k: block.get(k) or 0 for k in
            ("rewritten", "unavailable", "raw_only_fence", "refusals")}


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

    if outage == 0 and refused == 0:
        print(f"\nMISSED THE WINDOW: {moved['rewritten']} turns all transformed normally.")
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
    return 0


if __name__ == "__main__":
    sys.exit(main())
