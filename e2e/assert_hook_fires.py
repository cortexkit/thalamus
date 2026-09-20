#!/usr/bin/env python3
"""Assert a function hook saw a real compaction, and that observing it changed nothing.

The offline spike proved the `session.compact` contract under the engine's own test host:
the trigger arrives, a subagent names itself, handles survive a round trip, and the hook
decides the output. What it could not prove is that any of this happens in a live session,
and the handles it observed were ones the test itself supplied.

This runs against a real Claude Code binary driving real compactions, so a pass here is
the first evidence that the split is available at all. A failure retires the split rather
than the probe.
"""
import argparse
import glob
import json
import os
import sys


def records(path):
    """Every probe record, refusing rather than skipping a line it cannot read.

    This produces a verdict, so a corrupt line has to stop it: skipping one would shrink
    the population being certified over while still reporting a pass. The writer composes
    each line whole before writing, so an unreadable line means something is wrong that
    this check is not equipped to interpret.
    """
    if not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as handle:
        for number, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except ValueError as exc:
                raise SystemExit(f"probe record {number} is unreadable: {exc}")
    return out


def compaction_requests(capture_dir):
    """Forwarded bodies whose newest message carries the harness compaction prompt.

    Counted independently of the probe so the two can disagree. A probe that recorded
    nothing is only meaningful beside evidence that a compaction happened at all -- and
    without this, zero records and zero compactions look identical.
    """
    seen = 0
    for path in sorted(glob.glob(os.path.join(capture_dir, "*-fwd-body"))):
        try:
            with open(path, "rb") as handle:
                body = handle.read()
        except OSError:
            continue
        # The same marker the gateway's own recogniser keys on.
        if b"Your task is to create a detailed summary of the conversation" in body:
            seen += 1
    return seen


def successors(capture_dir, after_ms):
    """Forwarded bodies sent after a compaction, oldest first.

    Selected by the capture's own modification time rather than by exchange number, so a
    run that rotated or restarted cannot pair a record with a body from before the
    compaction it describes.
    """
    out = []
    for path in sorted(glob.glob(os.path.join(capture_dir, "*-fwd-body"))):
        try:
            stamp = os.path.getmtime(path) * 1000.0
        except OSError:
            continue
        if stamp >= after_ms:
            out.append(path)
    return out


def carries(path, shape):
    """Whether a forwarded body contains every message the hook returned."""
    try:
        with open(path, "rb") as handle:
            body = handle.read()
    except OSError:
        return False
    for piece in shape:
        head = (piece.get("head") or "").strip()
        if not head:
            continue
        if head.encode("utf-8") not in body:
            return False
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe-log", default="/state/work/hook-probe.jsonl")
    ap.add_argument("--capture-dir", default="/state/data/thalamus/aiproxy-dump")
    ap.add_argument(
        "--require-carry",
        action="store_true",
        help="also assert the returned array reaches the successor's first two turns",
    )
    args = ap.parse_args()

    checks = 0
    failures = []

    rows = records(args.probe_log)
    native = compaction_requests(args.capture_dir)

    print(f"probe records {len(rows)}")
    print(f"compaction requests on the wire {native}")

    # Established before anything is read from the probe: an instrument that could not
    # have observed its subject has nothing to say about it, and a zero here would
    # otherwise read as "hooks do not fire".
    if native == 0 and not rows:
        raise SystemExit(
            "no compaction happened in this run, so the probe was never given the "
            "chance to fire: this says nothing about hooks"
        )

    checks += 1
    if not rows:
        failures.append(
            f"{native} compaction(s) reached the wire and the hook recorded none: "
            "function hooks did not fire in a live session"
        )

    for index, row in enumerate(rows):
        checks += 1
        if row.get("saw") != "session.compact":
            failures.append(f"record {index}: unexpected event {row.get('saw')!r}")

        checks += 1
        if row.get("trigger") not in ("manual", "auto", "plugin", "precompute"):
            failures.append(f"record {index}: trigger {row.get('trigger')!r} is not a declared one")

        # The property the split rests on. Identity arriving from the engine is what
        # replaces synthesising it from message content, so a live compaction carrying no
        # handles would retire that half of the design even if the hook fired.
        checks += 1
        if not row.get("messageCount"):
            failures.append(f"record {index}: the hook saw no messages")
        elif row.get("handlesPresent") != row.get("messageCount"):
            failures.append(
                f"record {index}: {row.get('handlesPresent')} of {row.get('messageCount')} "
                "messages carried an engine handle; identity is not being handed over"
            )

        # Non-interference, asserted from the record rather than trusted from the source.
        checks += 1
        if row.get("coreSkipped") is not None:
            failures.append(
                f"record {index}: the engine declined its own compaction "
                f"({row['coreSkipped']!r}), so this run cannot show delegation is clean"
            )
        elif not row.get("coreMessages"):
            failures.append(f"record {index}: the engine produced no messages to delegate")

    # Whether the array the hook RETURNED is the array the successor runs on. A separate
    # property from the hook firing, one call later, and the one the preservation contract
    # turns on: if turn 2 carries it verbatim, carry is native and needs no marker; if
    # turn 2 rebuilds from engine state we cannot see, the existing obligation stands.
    #
    # Off by default because a run whose compaction ends the conversation has no successor
    # turns, and absence there is a property of the drive rather than of the engine.
    if args.require_carry:
        for index, row in enumerate(rows):
            shape = [p for p in row.get("coreShape") or [] if (p.get("head") or "").strip()]
            checks += 1
            if not shape:
                failures.append(f"record {index}: nothing recorded to look for downstream")
                continue
            following = successors(args.capture_dir, row.get("atMs", 0))[:2]
            if not following:
                failures.append(
                    f"record {index}: no request followed this compaction, so carry "
                    "cannot be observed in this run"
                )
                continue
            for turn, path in enumerate(following, 1):
                checks += 1
                if not carries(path, shape):
                    failures.append(
                        f"record {index} turn {turn}: {os.path.basename(path)} does not "
                        "carry the messages the hook returned"
                    )

    for line in failures:
        print(f"FAIL {line}")
    print(f"{checks - len(failures)}/{checks} checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
