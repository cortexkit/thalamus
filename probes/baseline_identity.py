#!/usr/bin/env python3
"""Report and repair frozen baselines that cannot say which session they came from.

A frozen baseline is a copy of selected capture files, kept as evidence for a drive.
The bodies are named by exchange id, and exchange ids are per-instance: a gateway
restart begins numbering again. So a baseline holding only bodies can be joined to a
different instance's exchange of the same number, silently and with no tell. The
identity lives in the `-req-meta.json` beside each body, and a copy step that took
only the bodies produced an artefact that answers the wrong question rather than
declining to answer.

Repair pairs by CONTENT, never by exchange id: a candidate meta is accepted only when
the capture directory holds a body byte-identical to the frozen one. Pairing by number
is what the missing identity would have let us do wrongly in the first place.
"""

import argparse
import glob
import hashlib
import json
import os
import shutil
import sys

RIG = os.path.expanduser("~/.local/share/cortexkit/ckdev-rig")
DEFAULT_BASELINES = os.path.join(RIG, "baselines-thalamus-*")
DEFAULT_CAPTURES = os.path.join(RIG, "data/thalamus/aiproxy-dump")

BODY_SUFFIXES = ("-fwd-body", "-req-body", "-resp-body")


def digest(path):
    try:
        with open(path, "rb") as handle:
            return hashlib.sha256(handle.read()).hexdigest()
    except OSError:
        return None


def exchange_of(name):
    """The leading exchange id of a capture filename, or None.

    Names are not uniformly `NNN-kind`: some carry a stage prefix (`leg7-688-req-body`),
    so the id is the last dash-separated field before the kind rather than the first.
    """
    for suffix in BODY_SUFFIXES:
        if name.endswith(suffix):
            stem = name[: -len(suffix)]
            return stem.rsplit("-", 1)[-1]
    return None


def session_of_meta(path):
    try:
        with open(path) as handle:
            meta = json.load(handle)
    except (OSError, ValueError):
        return None
    for pair in meta.get("headers") or []:
        if (isinstance(pair, list) and len(pair) == 2
                and pair[0].lower() == "x-claude-code-session-id"):
            return pair[1]
    return None


def audit(directory):
    """Which bodies in this baseline have identity beside them, and which do not."""
    names = sorted(os.listdir(directory))
    bodies = [n for n in names if exchange_of(n)]
    attributed, orphaned = [], []
    for body in bodies:
        exchange = exchange_of(body)
        prefix = body[: body.rindex("-", 0, body.rindex("-"))] if body.count("-") > 1 else exchange
        candidates = [n for n in names if n.endswith("-req-meta.json") and exchange_of(n + "-fwd-body") == exchange]
        # A meta names its exchange the same way a body does; match on the id alone
        # within one baseline, since a baseline never mixes instances by construction.
        meta = next((n for n in names
                     if n.endswith("-req-meta.json") and n.rsplit("-", 2)[-3:-2] == [exchange]), None)
        if meta is None:
            meta = next((n for n in names
                         if n.endswith("-req-meta.json") and exchange in n), None)
        if meta:
            attributed.append((body, meta))
        else:
            orphaned.append(body)
    return attributed, orphaned


def repair(directory, captures, apply_changes):
    """Copy in the missing identity files, pairing by body content rather than by id."""
    _, orphaned = audit(directory)
    repaired, refused = [], []
    for body in orphaned:
        exchange = exchange_of(body)
        frozen = digest(os.path.join(directory, body))
        # The capture body must be byte-identical, or this is a different instance's
        # exchange wearing the same number -- exactly the join the missing meta invites.
        candidate_body = os.path.join(captures, f"{exchange}-fwd-body")
        candidate_meta = os.path.join(captures, f"{exchange}-req-meta.json")
        if not (os.path.exists(candidate_body) and os.path.exists(candidate_meta)):
            refused.append((body, "no candidate in captures"))
            continue
        if not body.endswith("-fwd-body"):
            # Only forwarded bodies can be content-matched against the capture dir;
            # request and response bodies would need their own comparison and a
            # mismatch there says nothing about the meta's provenance.
            refused.append((body, "not content-comparable"))
            continue
        if digest(candidate_body) != frozen:
            refused.append((body, "capture body differs: different instance"))
            continue
        session = session_of_meta(candidate_meta)
        if not session:
            refused.append((body, "candidate meta carries no session"))
            continue
        if apply_changes:
            shutil.copy2(candidate_meta, os.path.join(directory, f"{exchange}-req-meta.json"))
        repaired.append((body, session))
    return repaired, refused


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baselines", default=DEFAULT_BASELINES,
                        help="glob of baseline directories")
    parser.add_argument("--captures", default=DEFAULT_CAPTURES,
                        help="capture directory to recover identity from")
    parser.add_argument("--repair", action="store_true",
                        help="copy recoverable identity files in (default: report only)")
    args = parser.parse_args()

    directories = sorted(d for d in glob.glob(args.baselines) if os.path.isdir(d))
    if not directories:
        print(f"  no baseline directories matched {args.baselines}")
        return 2

    total_orphaned = total_repaired = 0
    for directory in directories:
        attributed, orphaned = audit(directory)
        if not attributed and not orphaned:
            continue
        print(f"  {os.path.basename(directory)}: {len(attributed)} attributed, "
              f"{len(orphaned)} UNUSABLE")
        total_orphaned += len(orphaned)
        if orphaned:
            repaired, refused = repair(directory, args.captures, args.repair)
            total_repaired += len(repaired)
            for body, session in repaired:
                verb = "recovered" if args.repair else "recoverable"
                print(f"    {verb}: {body} -> {session}")
            for body, why in refused:
                print(f"    unrecoverable: {body} ({why})")

    if total_orphaned == 0:
        print("\n  every body carries identity beside it")
        return 0
    print(f"\n  {total_orphaned} unusable, {total_repaired} "
          f"{'recovered' if args.repair else 'recoverable'}")
    if not args.repair:
        print("  re-run with --repair to copy the identity files in")
    return 0


if __name__ == "__main__":
    sys.exit(main())
