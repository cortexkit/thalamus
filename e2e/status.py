#!/usr/bin/env python3
"""What the stack did, read from its own durable state rather than from a transcript.

Run inside the container. Reports the gateway's per-turn decisions, what the fake
provider received, and whether the tools reached the wire, so a run can be judged on
what the modules recorded rather than on what the model said.
"""
import glob
import json
import os

STATE = "/state/data/thalamus"
FAKE = "/state/fake/requests.jsonl"


def decisions():
    rows = []
    for path in glob.glob(os.path.join(STATE, "aiproxy-state/decisions/*")):
        with open(path) as fh:
            for line in fh:
                try:
                    rows.append(json.loads(line))
                except ValueError:
                    pass
    return sorted(rows, key=lambda r: r.get("exchange_id", 0))


def newest_request():
    bodies = glob.glob(os.path.join(STATE, "aiproxy-dump/*-req-body"))
    if not bodies:
        return None
    with open(max(bodies, key=os.path.getmtime)) as fh:
        return json.load(fh)


def main():
    rows = decisions()
    print(f"gateway decisions: {len(rows)}")
    for r in rows[-6:]:
        print(
            f"  ex{r.get('exchange_id')}: {r.get('outcome')}"
            f"  {r.get('nmsgs')} msgs  {r.get('wall_ms')}ms"
            f"  {r.get('reason') or ''}"
        )

    outcomes = {}
    for r in rows:
        outcomes[r.get("outcome")] = outcomes.get(r.get("outcome"), 0) + 1
    print(f"outcomes: {outcomes}")

    req = newest_request()
    if req:
        names = [t.get("name", "") for t in (req.get("tools") or [])]
        ctx = [n for n in names if "ctx_" in n]
        print(f"newest request: {len(req.get('messages') or [])} messages, {len(names)} tools")
        print(f"  ctx_ tools on the wire: {len(ctx)}")

    if os.path.exists(FAKE):
        with open(FAKE) as fh:
            fake = [json.loads(line) for line in fh if line.strip()]
        turns = [f for f in fake if f.get("kind") != "chat_completion"]
        summaries = [f for f in fake if f.get("kind") == "chat_completion"]
        compactions = [f for f in turns if f.get("is_compaction")]
        print(f"fake provider: {len(turns)} harness turn(s), {len(summaries)} summary call(s)")
        print(f"  compaction requests seen: {len(compactions)}")


if __name__ == "__main__":
    main()
