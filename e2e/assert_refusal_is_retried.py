#!/usr/bin/env python3
"""Check what the harness does with a refused turn, against the real binary.

The gateway refuses a turn rather than substituting a different conversation when it
cannot produce a folded array. Whether that is cheap or expensive for the user rests
entirely on the harness retrying the status it is refused with: a bounce that finishes
inside the retry window is invisible, and the same bounce without retries is a failed
turn for every request in it.

That behaviour is the harness's, not ours. It was measured once against one version and
nothing in either repository would notice it changing -- a harness upgrade could turn
every short transform bounce into a user-visible failure, and the first report would come
from a user. This runs the real binary against a provider told to refuse, so the premise
is checked rather than remembered.

Measured while writing this, against Claude Code 2.1.223 through the gateway: every status
tried (400, 401, 403, 404, 422, 429, 503) is retried the same 12 times over about three
minutes before the harness gives up. So the retrying is not specific to 503, and the choice
of status buys the message rather than the retries.

WHAT THIS CANNOT DO: induce the failure it watches for. A harness that retries cannot be
made not to, so the giving-up branch is exercised by reasoning rather than by a control --
it fires when the provider sees exactly one attempt. What is genuinely controlled is the
other direction: refusals followed by a served reply, and refusals that exhaust the budget
without one, produce different verdicts.

Exit 0 passes, 1 fails, 2 refuses to answer.
"""
import argparse
import json
import os
import subprocess
import sys
import time

CONTROL = os.environ.get("FAKE_CONTROL", "/state/fake/control.json")
LOG = os.environ.get("FAKE_LOG", "/state/fake/requests.jsonl")


def arm_refusals(count, status):
    """Ask the running provider to refuse the next `count` replies with `status`.

    Written to the file it re-reads rather than passed as environment: the provider
    starts before this script, so its environment is fixed by now and exporting a value
    here would arm nothing while appearing armed.
    """
    os.makedirs(os.path.dirname(CONTROL), exist_ok=True)
    with open(CONTROL, "w") as handle:
        json.dump({"refuse_count": count, "refuse_status": status}, handle)


def disarm():
    with open(CONTROL, "w") as handle:
        json.dump({}, handle)


def provider_counts():
    """Requests the provider has seen, split into refused and served.

    Both are needed, and the refusal count alone is the trap: it is bounded by how many
    refusals were ARMED, so a run that arms three and is retried through all of them
    looks identical to one that arms three and stops after the third. What separates
    them is the TOTAL, because a client that gives up makes no further request while one
    that retries goes on to be served.
    """
    if not os.path.exists(LOG):
        return 0, 0
    refused = served = 0
    with open(LOG) as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("refused_with") is not None:
                refused += 1
            elif "turn" in row:
                served += 1
    return refused, served


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", type=int, default=503)
    ap.add_argument("--refusals", type=int, default=3)
    ap.add_argument("--timeout", type=int, default=240)
    ap.add_argument("--gateway", default="http://127.0.0.1:8377")
    ap.add_argument("--mcp-config", default="/e2e/mcp.json")
    args = ap.parse_args()

    refused_before, served_before = provider_counts()
    arm_refusals(args.refusals, args.status)
    # The same environment the driver uses. Without it the harness talks to the real
    # provider rather than the gateway, and refuses to run at all for want of a login --
    # which presents as the harness failing rather than as the test being misconfigured.
    env = dict(os.environ)
    env.update({
        "ANTHROPIC_BASE_URL": args.gateway,
        "ANTHROPIC_API_KEY": "fake",
        "XDG_RUNTIME_DIR": "/run/ck",
        "TERM": "xterm-256color",
    })

    try:
        started = time.time()
        proc = subprocess.run(
            [
                "claude", "-p", "reply with the word ok", "--model", "haiku",
                "--mcp-config", args.mcp_config, "--strict-mcp-config",
                "--dangerously-skip-permissions",
            ],
            capture_output=True,
            text=True,
            timeout=args.timeout,
            cwd="/state/work",
            env=env,
        )
        took = time.time() - started
    except subprocess.TimeoutExpired:
        disarm()
        print(f"REFUSED: the harness did not finish within {args.timeout}s")
        return 2
    finally:
        disarm()

    refused_now, served_now = provider_counts()
    sent = refused_now - refused_before
    served = served_now - served_before
    print(
        f"  provider refused {sent} time(s) with {args.status} and then served {served}; "
        f"harness took {took:.0f}s"
    )

    # The provider must actually have refused, or the run says nothing about refusals.
    # Without this a disarmed control, a mistyped key, or a provider restart all present
    # as the harness sailing through -- which reads exactly like a pass.
    if sent == 0:
        print(
            "REFUSED: the provider never refused, so this run cannot say whether a "
            "refusal is retried"
        )
        return 2

    # The decisive reading: the harness came BACK after being refused. Measured as total
    # attempts rather than refusals, because the refusal count is capped by what was
    # armed -- arming one refusal and being retried through it yields exactly one, which
    # under a refusal-count test reads as giving up.
    retried = (sent + served) > 1
    # Judged by the harness completing with output, not by what the reply says: this
    # provider answers with its own fixed text regardless of the prompt, so asserting on
    # requested wording fails on a run where everything worked.
    answered = proc.returncode == 0 and proc.stdout.strip() != ""

    if retried and answered:
        print(
            f"PASS: the harness retried past {sent - 1} refusal(s) and still got its "
            f"answer, so a transform bounce inside that window stays invisible"
        )
        return 0

    if not retried:
        print(
            f"FAIL: the harness gave up after ONE {args.status}. Refusing a turn is now "
            "a visible failure per request rather than a transparent retry, and the "
            "refusal design's cost argument no longer holds -- re-measure before "
            "shipping anything that depends on it"
        )
        return 1

    print(
        f"FAIL: the harness retried {sent} time(s) but never got an answer "
        f"(exit {proc.returncode}); a recovering transform should have been served"
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
