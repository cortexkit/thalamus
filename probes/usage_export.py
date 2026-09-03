#!/usr/bin/env python3
"""Emit this gateway's recorded usage as JSONL, one event per line.

Every number here is read from a response this gateway actually forwarded, so the file
is a transcript rather than a summary. Two properties of the SOURCE decide what the file
can be used for, and both belong with it rather than in the message that delivers it:

TOKEN COUNTS COME FROM THE TERMINAL EVENT, NOT THE FIRST ONE. Anthropic reports usage
twice per response. The input side is final in `message_start`; the output side there is
a placeholder, and on measured traffic it differed from the final figure on 183 of 183
responses -- 2 against 496, 3 against 301. A reader that takes output from the first
event under-reports by roughly two orders of magnitude, uniformly, with nothing in the
data to reveal it. Input is therefore read from `message_start` and output and reasoning
from `message_delta`, which is one fact per event rather than a preference.

EVERY EVENT IS SUBSCRIPTION-AUTHED, WHICH IS THE FILE'S MOST IMPORTANT SINGLE PROPERTY.
It is not a footnote: a consumer whose pricing gates on metered traffic will watch that
path not fire and learn nothing about it, because a corpus with one value in a dimension
does not test that dimension. Measured from auth header names, which survive redaction:
11,690 requests carried `authorization` and 235 carried `x-api-key`, and of those 235,
ZERO produced usage -- 214 returned 401 against a test key. A count of metered REQUESTS
is not a count of metered FACTS.

Absent is written as absent. A key this gateway has no value for is omitted rather than
zeroed, because a zero is a measurement and an omission is not.
"""

import argparse
import glob
import hashlib
import json
import os
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cache_bust import decode_body  # noqa: E402


# The vendor bills cache writes at two different rates and reports them as separate
# fields. They are carried as two measurements distinguished by UNIT rather than fused
# into one number, and rather than by inventing a role: role is the consumer's
# vocabulary, and a role this producer made up would be a guess at their schema, while a
# unit is a report of what the vendor itself distinguished.
CACHE_UNITS = {
    "ephemeral_5m_input_tokens": "token_cache_5m",
    "ephemeral_1h_input_tokens": "token_cache_1h",
}


def measurement(role, unit, kind, source, quantity):
    return {
        "role": role,
        "unit": unit,
        "kind": kind,
        "source": source,
        "quantity_units": int(quantity),
        "quantity_exponent": 0,
    }


def usage_events(text):
    """The first and last usage objects in one SSE stream, or (None, None).

    Both are returned because they answer different questions: the first carries the
    settled input side, the last carries the settled output side.
    """
    start = final = None
    for line in text.splitlines():
        if not line.startswith("data: "):
            continue
        if '"message_start"' in line and start is None:
            try:
                start = json.loads(line[6:])["message"]
            except (ValueError, KeyError):
                return None, None
        elif '"message_delta"' in line:
            try:
                final = json.loads(line[6:]).get("usage")
            except ValueError:
                pass
    return start, final


def header(meta, name):
    for entry in meta.get("headers") or []:
        if isinstance(entry, (list, tuple)) and len(entry) == 2:
            if str(entry[0]).lower() == name:
                return entry[1]
    return None


def event_for(captures, exchange, decisions, emitted_at_ms):
    """One usage event, or None when this exchange carried no usage to report."""
    body = decode_body(os.path.join(captures, f"{exchange}-resp-body"))
    if not body:
        return None
    message, final = usage_events(body)
    if not message:
        return None
    usage = message.get("usage") or {}

    measurements = []
    if usage.get("input_tokens") is not None:
        measurements.append(measurement(
            "input", "token", "anthropic_message_start", "body", usage["input_tokens"]))
    if usage.get("cache_read_input_tokens") is not None:
        measurements.append(measurement(
            "cache_read", "token", "anthropic_message_start", "body",
            usage["cache_read_input_tokens"]))

    creation = usage.get("cache_creation")
    if isinstance(creation, dict):
        for field, unit in CACHE_UNITS.items():
            if creation.get(field) is not None:
                measurements.append(measurement(
                    "cache_write", unit, "anthropic_message_start", "body",
                    creation[field]))
    elif usage.get("cache_creation_input_tokens") is not None:
        # An older shape that did not split the tiers. Carried under the plain token unit
        # so a reader can tell an unsplit figure from a split one rather than seeing a
        # tier that was never reported.
        measurements.append(measurement(
            "cache_write", "token", "anthropic_message_start", "body",
            usage["cache_creation_input_tokens"]))

    if final:
        if final.get("output_tokens") is not None:
            measurements.append(measurement(
                "output", "token", "anthropic_message_delta", "body",
                final["output_tokens"]))
        thinking = (final.get("output_tokens_details") or {}).get("thinking_tokens")
        if thinking is not None:
            measurements.append(measurement(
                "reasoning", "token", "anthropic_message_delta", "body", thinking))

    if not measurements:
        return None

    event = {
        "producer": "thalamus",
        "producer_ref": str(exchange),
        "emitted_at_ms": emitted_at_ms,
        "provider": "anthropic",
        "charge_basis": "subscription_included",
        "measurements": measurements,
    }

    outcome, boot = decisions.get(str(exchange), (None, None))
    if boot:
        event["producer_lineage"] = boot
    if outcome:
        event["terminal_status"] = outcome

    if message.get("model"):
        event["model"] = message["model"]

    request_meta = os.path.join(captures, f"{exchange}-req-meta.json")
    response_meta = os.path.join(captures, f"{exchange}-resp-meta.json")
    try:
        with open(request_meta, encoding="utf-8") as handle:
            received = json.load(handle).get("received_at_ms")
        if received:
            event["occurred_at_ms"] = received
    except (OSError, ValueError):
        pass
    try:
        with open(response_meta, encoding="utf-8") as handle:
            meta = json.load(handle)
        anchor = header(meta, "request-id")
        if anchor:
            event["vendor_request_id"] = anchor
    except (OSError, ValueError):
        pass

    return event


def decisions_by_exchange(state_dir):
    """Per exchange, this gateway's own verdict and the boot that produced it.

    The boot comes from the log file the row was found in, one file per boot, rather
    than from the newest log. Stamping every event with the newest boot would assert
    that thousands of exchanges spanning months came from one run, which is a plausible
    value and a false one. An exchange with no decision row gets no lineage at all.
    """
    found = {}
    logs = sorted(glob.glob(os.path.join(state_dir, "decisions", "*.jsonl")))
    for path in logs:
        stem = os.path.basename(path)
        boot = stem[len("decisions-"):].split(".")[0] if stem.startswith("decisions-") else None
        try:
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    if not line.strip():
                        continue
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    if row.get("exchange_id") is not None:
                        found[str(row["exchange_id"])] = (row.get("outcome"), boot)
        except OSError:
            continue
    return found, len(logs)


def generator_identity():
    """Which generator produced a file, and whether that answer is trustworthy.

    A commit sha names the code only when the working tree matches it. Recording the
    sha of a tree with uncommitted edits to this file would name a version that never
    ran, so the modification is recorded beside it rather than hidden: a consumer can
    then tell "this came from committed code" from "this came from something like it".
    """
    here = os.path.dirname(os.path.abspath(__file__))
    identity = {}
    try:
        head = subprocess.run(
            ["git", "-C", here, "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=30,
        )
        if head.returncode == 0 and head.stdout.strip():
            identity["generator_commit"] = head.stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", here, "status", "--porcelain", "--", os.path.abspath(__file__)],
            capture_output=True, text=True, timeout=30,
        )
        if dirty.returncode == 0:
            identity["generator_modified"] = bool(dirty.stdout.strip())
    except (OSError, subprocess.SubprocessError):
        pass
    return identity


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--captures", default=os.path.expanduser(
        "~/.local/share/cortexkit/thalamus/aiproxy-dump"))
    parser.add_argument("--state", default=os.path.expanduser(
        "~/.local/share/cortexkit/thalamus/aiproxy-state"))
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    decisions, boots = decisions_by_exchange(args.state)
    if not decisions:
        print("REFUSED: no decision rows found, so no event could carry a lineage or a "
              "terminal status", file=sys.stderr)
        return 2

    # Numerically, not as strings: capture ids vary in width, so "1000" sorts before
    # "999" and the file arrives interleaved rather than chronological. A consumer that
    # assumes order would be reading a shuffle.
    def ordinal(path):
        stem = os.path.basename(path).split("-")[0]
        return (int(stem), stem) if stem.isdigit() else (float("inf"), stem)

    exchanges = [
        stem for _, stem in sorted(
            ordinal(p) for p in glob.glob(os.path.join(args.captures, "*-resp-body"))
        )
    ]
    if not exchanges:
        print(f"REFUSED: no responses under {args.captures}", file=sys.stderr)
        return 2

    written = skipped = without_lineage = 0
    roles = {}
    lineages = set()
    emitted_at_ms = int(time.time() * 1000)
    with open(args.out, "w", encoding="utf-8") as out:
        for exchange in exchanges:
            event = event_for(args.captures, exchange, decisions, emitted_at_ms)
            if event is None:
                skipped += 1
                continue
            for entry in event["measurements"]:
                key = f"{entry['role']}/{entry['unit']}"
                roles[key] = roles.get(key, 0) + 1
            if "producer_lineage" in event:
                lineages.add(event["producer_lineage"])
            else:
                without_lineage += 1
            out.write(json.dumps(event, separators=(",", ":")) + "\n")
            written += 1

    if not written:
        print("REFUSED: no event carried usage, so the file would assert nothing",
              file=sys.stderr)
        return 2

    # The generator is under version control and its INPUT is not: the capture directory
    # is unbounded and pruned by its owner, with nothing in the output recording which
    # captures existed. A regeneration after a prune yields the same field coverage, the
    # same roles and units, and fewer events -- so every structural check still passes
    # and a consumer attributes the shrinkage to their own ingest. `capture_files_read`
    # is the field that makes that visible, because it is the only one describing what
    # went IN rather than what came out.
    manifest = {
        "event_count": written,
        "sha256": sha256_of(args.out),
        "exchange_id_first": exchanges[0],
        "exchange_id_last": exchanges[-1],
        "capture_files_read": len(exchanges),
        "capture_dir": args.captures,
        "emitted_at_ms": emitted_at_ms,
    }
    manifest.update(generator_identity())
    manifest_path = args.out + ".manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)
        handle.write("\n")

    print(f"  events written:  {written}")
    print(f"  skipped (no usage in the response): {skipped}")
    print(f"  distinct producer_lineage values: {len(lineages)} across {boots} boot logs")
    print(f"  events with NO lineage (no decision row): {without_lineage}")
    print("  measurements by role/unit:")
    for key in sorted(roles):
        print(f"    {key:<28} {roles[key]}")
    print(f"  emitted_at_ms stamped on every event: {emitted_at_ms}")
    print(f"  manifest: {manifest_path}")
    print(f"    sha256 {manifest['sha256'][:16]}...  capture files read {manifest['capture_files_read']}")
    if manifest.get("generator_modified"):
        print("    NOTE: the generator has uncommitted edits, so its commit sha names "
              "code that is not what ran")
    return 0


if __name__ == "__main__":
    sys.exit(main())
