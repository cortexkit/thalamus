#!/usr/bin/env python3
"""Join a retained cache alert to provider captures and MC's recorded decision.

This prints evidence, not an entitlement verdict. A scheduler label alone cannot
establish whether rewriting previously cached content was necessary.
"""
import argparse
import json
import sqlite3
from pathlib import Path


def inspect(captures, transforms, database, alert):
    exchange = str(alert["exchange"])
    meta = json.loads((captures / f"{exchange}-req-meta.json").read_text())
    timestamp = meta["received_at_ms"]
    headers = dict(meta.get("headers", []))
    session = headers.get("x-claude-code-session-id")
    if not session or session != alert["session"]:
        raise ValueError("alert/capture session mismatch or missing identity")
    with sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True) as connection:
        rows = connection.execute(
            "SELECT session_id,scheduler_interesting_history FROM mc_pass_trace "
            "WHERE session_id=? OR substr(session_id,1,?)=?",
            (session, len(session) + 1, session + "␟"),
        ).fetchall()
    matches = []
    for lineage, history in rows:
        for entry in json.loads(history):
            observed = entry.get("request_observed_at_ms")
            if isinstance(observed, int) and abs(observed - timestamp) <= 2:
                matches.append((lineage, entry))
    if len(matches) > 1:
        raise ValueError(f"ambiguous retained decisions: {len(matches)}")
    if matches:
        lineage, decision = matches[0]
        fingerprint = decision["full_array_fingerprint"]
    else:
        # Mandatory descents may have no interesting-scheduler row. Correlate the
        # independently stamped transform request instead; do not invent a decision.
        candidates = {}
        for path in transforms.glob("*.meta.json"):
            metadata = json.loads(path.read_text())
            key = metadata.get("conversation_key", "")
            stamp = metadata.get("ts_ms", 0)
            if key.split("␟")[0] != session or not timestamp - 2 <= stamp <= timestamp + 1_500_000:
                continue
            fp = metadata.get("full_array_fingerprint", "")
            candidate_path = transforms / f"{fp[:16]}.request.json"
            if not candidate_path.exists():
                continue
            candidate = json.loads(candidate_path.read_text())
            observed = candidate.get("request_observed_at_ms")
            if (isinstance(observed, int) and abs(observed - timestamp) <= 2
                    and candidate.get("full_array_fingerprint") == fp
                    and candidate.get("session_id") == key):
                candidates[(key, fp)] = True
        if len(candidates) != 1:
            raise ValueError(f"no retained decision; expected one request correlation, found {len(candidates)}")
        lineage, fingerprint = next(iter(candidates))
        decision = None
    request_path = transforms / f"{fingerprint[:16]}.request.json"
    request = json.loads(request_path.read_text())
    if request.get("full_array_fingerprint") != fingerprint or request.get("session_id") != lineage:
        raise ValueError("request fingerprint or lineage does not match decision")
    observed = request.get("request_observed_at_ms")
    if not isinstance(observed, int) or abs(observed - timestamp) > 2:
        raise ValueError("request timestamp does not match capture")
    if decision is not None and observed != decision["request_observed_at_ms"]:
        raise ValueError("request timestamp does not match decision")
    responses = []
    for path in transforms.glob(f"*-{fingerprint[:16]}.response.json"):
        response = json.loads(path.read_text())
        if response.get("full_array_fingerprint") == fingerprint:
            responses.append((path, response))
    if len(responses) != 1:
        raise ValueError(f"expected one fingerprint-matched response, found {len(responses)}")
    response_path, response = responses[0]
    return {
        "alert": alert,
        "received_at_ms": timestamp,
        "lineage": lineage,
        "request_path": str(request_path),
        "response_path": str(response_path),
        "usage": request.get("usage"),
        "decision": decision,
        "response": {k: v for k, v in response.items() if not isinstance(v, (dict, list))},
        "entitlement": "requires_review",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--exchange", type=int)
    parser.add_argument("--data", type=Path, default=Path.home() / ".local/share/cortexkit/thalamus")
    parser.add_argument("--database", type=Path, default=Path.home() / ".local/share/cortexkit/magic-context/store.db")
    args = parser.parse_args()
    try:
        chosen = None
        with args.log.open() as handle:
            for line in handle:
                if not line.startswith("{") or '"CACHE_SHORT_READ"' not in line:
                    continue
                value = json.loads(line)
                if args.exchange is None or int(value["exchange"]) == args.exchange:
                    chosen = value
        if chosen is None:
            raise ValueError("no matching retained alert")
        print(json.dumps(inspect(args.data / "aiproxy-dump", args.data / "aiproxy-response-dump", args.database, chosen), indent=2))
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        parser.exit(2, f"CANNOT_ATTRIBUTE: {error}\n")


if __name__ == "__main__":
    main()
