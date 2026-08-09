#!/usr/bin/env python3
"""Drive a reduction across a peer outage and report whether it survived.

The retry budget is a claim about elapsed time: a delivery keeps trying for long enough
that a consumer restarting does not lose the work. Nothing but a real outage tests that
claim. A test can only assert arithmetic over the constants, which stays true if the
retrying stops working at all.

WHAT THE OUTAGE LENGTH DOES AND DOES NOT CONTROL, measured rather than assumed: while
the consumer is a module the daemon launched from its config, the daemon notices it has
stopped answering and replaces it about eighty seconds later. So asking for a longer
outage does not hold the service away for longer -- past roughly that point a
REPLACEMENT answers, and the delivery lands however long the request was for. This
script therefore measures whether a delivery survives A PEER BEING REPLACED, which is
the outage that happens in operation, and it CANNOT reach budget exhaustion by asking
for more seconds.

The healing is a property of the consumer being CONFIGURED, not of how the outage was
induced: a provider that merely connected to the daemon is never relaunched by it,
because there is no recorded program to run, and there a requested duration means what
it says. Anywhere the consumer is configured, an outage "too long to survive" cannot be
produced this way at all -- exhausting the budget needs the healing suppressed rather
than a bigger number.

Reads its verdict from the consumer's durable ledger rather than from delivery counters,
since a counter reports what this process believes it did and the ledger records what
arrived.
"""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time

LEDGER = "/state/data/cortexkit/magic-context/store.db"


def ledger_command_ids():
    """The command ids the consumer has durably accepted."""
    if not os.path.exists(LEDGER):
        return set()
    con = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True)
    try:
        return {row[0] for row in con.execute("select command_id from mc_reduce_command_ledger")}
    finally:
        con.close()


def calls_on_the_wire():
    """Reduction tool-use ids the provider was asked for, read from its own log."""
    log = "/state/fake/requests.jsonl"
    if not os.path.exists(log):
        return set()
    found = set()
    with open(log) as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("reduce_tool_use_id"):
                found.add(row["reduce_tool_use_id"])
    return found


def interception_count():
    """How many reduction calls this gateway has collected from responses."""
    out = subprocess.run(
        [
            "subc-query",
            "/run/ck/subc-connection.json",
            "management",
            "thalamus",
            json.dumps({"method": "proxy.status"}),
        ],
        capture_output=True,
        text=True,
    ).stdout
    try:
        return int(json.loads(out).get("ctx_reduce", {}).get("intercepted", 0))
    except (ValueError, TypeError):
        return 0


def intercepted_since(baseline):
    return interception_count() > baseline


def consumer_pid():
    """The live consumer process, confirmed to exist at the moment it is returned.

    A process name lookup can return a pid that has since exited: modules are restarted
    by their supervisor, and a stale pid signals nothing while every later step behaves
    as though the outage began.
    """
    out = subprocess.run(
        ["pgrep", "-f", "ck-mc --subc"], capture_output=True, text=True
    ).stdout.split()
    for candidate in out:
        if os.path.exists(f"/proc/{candidate}"):
            return int(candidate)
    return None


def process_state(pid):
    """The kernel's single-letter run state for `pid`, or None if it is gone."""
    try:
        with open(f"/proc/{pid}/stat") as handle:
            return handle.read().rsplit(")", 1)[1].split()[0]
    except (OSError, IndexError):
        return None


def signal_consumer(pid, sig):
    subprocess.run(["kill", sig, str(pid)], check=False)


def suspend_and_confirm(pid):
    """Suspend the consumer and confirm the kernel actually stopped it.

    Sending the signal is not the same as the outage existing. If it fails, or the
    process exits first, every later step still runs and the result reads as an outage
    the delivery survived -- which is exactly the reading this script exists to produce,
    arrived at without an outage.
    """
    signal_consumer(pid, "-STOP")
    for _ in range(20):
        if process_state(pid) == "T":
            return True
        time.sleep(0.1)
    return False


CONTROL = os.environ.get("FAKE_CONTROL", "/state/fake/control.json")


def arm_reduction(drop, turn, stall_ms):
    """Ask the running provider to call the reduction tool, without restarting it.

    Written to the file it re-reads rather than passed as environment, because it was
    started before this script and its environment is fixed. Passing it here would arm
    nothing, the drive would call no reduction, and an outage arm would then report the
    reduction lost -- confirming a failure that never had a subject.
    """
    os.makedirs(os.path.dirname(CONTROL), exist_ok=True)
    with open(CONTROL, "w") as handle:
        json.dump(
            {"reduce_drop": drop, "reduce_turn": turn, "reduce_stall_ms": stall_ms},
            handle,
        )


def disarm_reduction():
    if os.path.exists(CONTROL):
        os.remove(CONTROL)


# How long the provider holds a reduction reply open after the tool call is on the wire.
#
# This is what makes the outage reachable. The call is collected when the response
# completes and delivered immediately after, so against a fast reply the two are
# microseconds apart and a fault triggered by seeing the call usually lands too late. The
# hold widens that gap to something a script can act inside, and it does so by slowing the
# PROVIDER: the gateway takes the same path it would against any slow model.
#
# It improves the odds rather than removing the race, so the guard below still stands. A
# run with no hold at all can still win by luck, which is why a single passing run is not
# evidence the hold is working; what it buys is that the usual outcome is a measurement
# instead of an admission.
STALL_MS = int(os.environ.get("FAKE_REDUCE_STALL_MS", "8000"))


def drive(turns, corpus):
    return subprocess.run(
        [sys.executable, "/e2e/drive.py", "--turns", str(turns), "--corpus", corpus],
        capture_output=True,
        text=True,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--outage-secs", type=int, required=True)
    ap.add_argument("--corpus", default="/corpus")
    ap.add_argument("--drop", default="3")
    ap.add_argument("--turns", type=int, default=6)
    ap.add_argument(
        "--reduce-turn",
        type=int,
        default=4,
        help="the turn to call the reduction on; must be late enough that interception "
        "can arm, which the opening passes of a session cannot",
    )
    ap.add_argument(
        "--expect",
        choices=["survives", "lost"],
        required=True,
        help="what this outage should produce. `lost` cannot be reached by a longer "
        "outage, since the supervisor replaces an unresponsive peer and the "
        "replacement answers; it needs that healing suppressed",
    )
    args = ap.parse_args()

    pid = consumer_pid()
    if pid is None:
        print("REFUSED: the consumer is not running, so there is no outage to induce")
        return 2

    before = ledger_command_ids()
    interceptions_before = interception_count()
    print(f"  ledger rows before: {len(before)}")

    # Called on a later turn of a longer session, not on the first turn of a short one.
    # A session's opening passes deliberately cannot arm interception, so a reduction
    # called there is never collected: nothing is queued, nothing can be lost to an
    # outage, and the run reports a loss whose subject never existed.
    arm_reduction(args.drop, turn=args.reduce_turn, stall_ms=STALL_MS)

    # The outage has to begin AFTER the request is served and BEFORE the delivery behind
    # it is attempted, which is a narrower window than it first appears.
    #
    # Suspending the consumer first does not work, and the reason is worth stating: with
    # the consumer unreachable the transform is unavailable, the pass falls back to the
    # guidance that cannot arm interception, and the reduction is never collected at all.
    # Nothing is queued, so nothing can be lost, and the run reports a loss that had no
    # subject.
    #
    # The trigger is the provider's own log. It records the tool call as it streams it,
    # which is strictly before the harness finishes reading the response and therefore
    # before the gateway collects the call at the end of it.
    seen_before = calls_on_the_wire()
    driver = subprocess.Popen(
        [sys.executable, "/e2e/drive.py", "--turns", str(args.turns), "--corpus", args.corpus],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    called = set()
    deadline = time.time() + 180
    while time.time() < deadline:
        called = calls_on_the_wire() - seen_before
        if called:
            break
        if driver.poll() is not None:
            break
        time.sleep(0.02)

    disarm_reduction()
    if not called:
        driver.wait(timeout=60)
        print("REFUSED: no reduction call on the wire, so there was nothing to lose")
        return 2

    if not suspend_and_confirm(pid):
        print(
            f"REFUSED: the consumer ({pid}) did not stop, so there was no outage; "
            f"its state is {process_state(pid)!r}"
        )
        return 2
    began = time.time()

    # The delivery has to still be OUTSTANDING at the moment the outage begins.
    #
    # Between the tool call appearing and the consumer stopping there is a real race, and
    # delivery often wins it: the drop is accepted in milliseconds, so the outage starts
    # after the work it was meant to interrupt has already finished. Every later step
    # still runs, the row is present at the end because it was present at the start, and
    # the run reports the delivery surviving an outage it never met.
    #
    # Refused rather than reported, because the two are indistinguishable afterwards: a
    # row that arrived early and a row that arrived late look identical in the ledger.
    if ledger_command_ids() - before:
        signal_consumer(pid, "-CONT")
        print(
            "REFUSED: the delivery completed before the outage began, so nothing was "
            "interrupted; this run cannot say whether the budget covers an outage"
        )
        return 2
    print(f"  reduction called ({sorted(called)}), consumer {pid} stopped behind it")

    # The outage lasts what was asked for, not however long the driver happens to take.
    #
    # Waiting for the driver first made the real outage max(requested, driver_time), which
    # is a coupling rather than a wait: turns driven while the transform is down are
    # refused, the harness retries a refusal with backoff, and the driver then takes
    # minutes. Measured on one build, requesting 60s produced outages between 99s and 180s,
    # and the long ones exceeded the delivery budget, so the run reported a lost delivery
    # while naming the requested duration and describing a much longer one.
    deadline = began + args.outage_secs
    try:
        driver.wait(timeout=max(0.0, deadline - time.time()))
    except subprocess.TimeoutExpired:
        driver.kill()
    remaining = deadline - time.time()
    if remaining > 0:
        time.sleep(remaining)
    held = time.time() - began
    signal_consumer(pid, "-CONT")
    if process_state(pid) == "T":
        print(f"REFUSED: the consumer ({pid}) did not resume, so nothing could arrive")
        return 2
    print(f"  consumer resumed after {held:.0f}s stopped")

    # Long enough for a delivery still inside its budget to land, and to notice one
    # that has given up.
    time.sleep(20)

    # A call that was never COLLECTED cannot be lost by delivery, and its absence from
    # the ledger would otherwise read as a delivery failure.
    if not intercepted_since(interceptions_before):
        print(
            "REFUSED: the reduction was called but never collected, so delivery was "
            "never involved; drive more turns before the call, or call it later"
        )
        return 2

    after = ledger_command_ids()
    arrived = after - before
    print(f"  ledger rows after:  {len(after)}  (new: {sorted(arrived)})")

    survived = bool(arrived)
    expected_survival = args.expect == "survives"
    if survived == expected_survival:
        print(f"PASS: the reduction {'survived' if survived else 'was lost'}, as expected")
        return 0

    if expected_survival:
        print(
            f"FAIL: nothing reached the ledger across a {args.outage_secs}s outage, "
            "so the budget did not cover it"
        )
        return 1

    print(
        f"INCONCLUSIVE: the reduction survived a {args.outage_secs}s outage. A longer "
        "request does not mean a longer absence -- the supervisor replaces an "
        "unresponsive peer and the replacement answers -- so this arm cannot show loss "
        "without that healing suppressed, and says so rather than reporting a defect"
    )
    return 3


if __name__ == "__main__":
    sys.exit(main())
