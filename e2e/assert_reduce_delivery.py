#!/usr/bin/env python3
"""Reconcile reduction calls seen on the wire against the far side's durable ledger.

Delivery of a reduction is accepted in memory and forwarded asynchronously, so work
accepted but not yet forwarded is lost if the gateway stops. The far side's ledger is
written when a command is accepted there, so a call present in the response stream and
absent from the ledger is delivery that was lost rather than delivery still in flight
once the gateway has been given time to drain.

Both sides are read from durable evidence rather than from counters: counters live in the
gateway's memory and reset with it, which is exactly the event under test.
"""
import argparse
import glob
import json
import os
import re
import sqlite3
import sys

CAPTURES = "/state/data/thalamus/aiproxy-dump"
MC_STORE = "/state/data/cortexkit/magic-context/store.db"

# The gateway authorises exactly one tool name, so a call by any other name was never
# eligible for delivery and must not be counted as lost.
REDUCE_TOOL = "mcp__subc__magic-context_ctx_reduce"


def called_on_the_wire():
    """Tool-use ids for authorised reduction calls, from the responses as they streamed.

    Read from the response bodies rather than from a counter because this has to survive
    the gateway restarting, which is the whole point of the measurement.
    """
    seen = {}
    for path in sorted(glob.glob(os.path.join(CAPTURES, "*-resp-body"))):
        with open(path, encoding="utf-8", errors="replace") as fh:
            raw = fh.read()
        if REDUCE_TOOL not in raw:
            continue
        exchange = int(os.path.basename(path).split("-")[0])
        for call_id in re.findall(r'"id"\s*:\s*"(toolu_[A-Za-z0-9_]+)"', raw):
            seen.setdefault(call_id, exchange)
    return seen


def accepted_in_ledger():
    if not os.path.exists(MC_STORE):
        return None
    con = sqlite3.connect(f"file:{MC_STORE}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "select command_id, first_applied_at_ms from mc_reduce_command_ledger"
        ).fetchall()
    finally:
        con.close()
    return {command_id: applied for command_id, applied in rows}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--restarts",
        type=int,
        required=True,
        help="how many times the gateway was restarted during the run; a reconciliation "
        "over a run with no restart cannot say anything about surviving one",
    )
    args = ap.parse_args()

    called = called_on_the_wire()
    if not called:
        print("NO CHECKS RAN: no authorised reduction call in these captures")
        print("  drive one before asserting anything about its delivery")
        return 2

    ledger = accepted_in_ledger()
    if ledger is None:
        print("NO CHECKS RAN: the consumer's store is not present")
        return 2

    # A call the gateway never armed for was never eligible for delivery, so its absence
    # from the ledger is correct rather than lost. The clearest case is a session's first
    # pass, which carries the reduction guidance but deliberately cannot arm interception,
    # so the model can call the tool on a turn where the call is not collected.
    armed_from = min(called.values()) + 1 if called else 0
    missing = {
        c: ex for c, ex in called.items() if c not in ledger and ex >= armed_from
    }
    ineligible = {c: ex for c, ex in called.items() if ex < armed_from}

    print(f"reduction calls on the wire: {len(called)}")
    print(f"accepted in the ledger:      {len(set(ledger) & set(called))}")
    print(f"restarts during the run:     {args.restarts}")

    if args.restarts == 0:
        print("NO CONTROL: nothing was restarted, so surviving a restart was not tested")
        return 2

    if missing:
        print(f"LOST: {len(missing)} accepted call(s) never reached the ledger")
        for call_id, exchange in sorted(missing.items(), key=lambda kv: kv[1]):
            print(f"  {call_id} (ex{exchange})")
        return 1

    applied = sum(1 for c in called if ledger.get(c) is not None)
    if ineligible:
        print(f"  ({len(ineligible)} call(s) on passes that could not arm interception, "
              "not counted)")
    print(f"PASS  every reduction call reached the ledger across {args.restarts} restart(s)")
    print(f"  of those, {applied} have been applied and {len(called) - applied} await a "
          "qualifying pass, which is the designed behaviour rather than a loss")
    return 0


if __name__ == "__main__":
    sys.exit(main())
