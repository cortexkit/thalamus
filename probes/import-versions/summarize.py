#!/usr/bin/env python3
"""Print one Markdown result row per version from a probe scratch directory."""

import argparse
import json
from pathlib import Path


def yes(value):
    return "yes" if value else "no" if value is False else "—"


def cell(value):
    return str(value).replace("\n", " ").replace("|", "&#124;").replace("`", "&#96;")


def missing(features):
    return ", ".join(key for key, value in features.items() if not value) or "none"


def oc(row):
    if row["outcome"] == "not finished":
        return [row["source"], "not finished", "—", "—", row["error"]]
    detail = row.get("error")
    if not detail:
        fields = sorted({f for diff in row.get("differences", [])
                         for f in ([change["path"] for change in diff["changes"]] if "changes" in diff else diff.keys())})
        detail = ", ".join(fields) or "—"
    return [row["source"], row["outcome"], missing(row["features"]), yes(row["bodies_changed"]), detail]


def pi(row):
    return [row["source"], row.get("header", "—"), yes(row.get("shape_matches")), yes(row.get("loaded")),
            yes(row.get("open_rewrote")), yes(row.get("turn_preserved_prefix")), yes(row.get("entries_match")),
            yes(row.get("messages_match")), yes(row.get("next_messages_match")), yes(row.get("next_context_matches")),
            missing(row.get("coverage", {})) if "coverage" in row else "—", row["outcome"],
            row.get("error") or row.get("target_read_error") or row.get("source_read_error") or "—"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=("oc", "pi"))
    parser.add_argument("scratch", type=Path)
    args = parser.parse_args()
    columns = ["Release", "Outcome", "Missing fixture features", "Stored rows changed on upgrade", "Detail"] if args.host == "oc" else [
        "Release", "Header", "Same shape", "Loaded", "Open rewrote", "Append only", "Entries match",
        "RPC messages match", "Next chat matches", "Next context matches", "Missing fixture features", "Outcome", "Detail",
    ]
    fmt = oc if args.host == "oc" else pi
    rows = (json.loads(p.read_bytes()) for p in args.scratch.glob(f"{args.host}-*/result.json"))
    print("| " + " | ".join(columns) + " |")
    print("| " + " | ".join(["---"] * len(columns)) + " |")
    for row in sorted(rows, key=lambda r: tuple(map(int, r["source"].split(".")))):
        print("| " + " | ".join(map(cell, fmt(row))) + " |")


if __name__ == "__main__":
    main()
