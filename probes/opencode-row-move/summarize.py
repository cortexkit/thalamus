#!/usr/bin/env python3
"""Print the findings lines of a rehearse.py transcript, shortened, for reading by eye.

Usage: python3 summarize.py transcript.jsonl [kind ...]
Without kinds it prints every line except schema, per-transaction writer lines and the
raw load-turn list; long values are cut to keep each line readable.
"""

import json
import sys

SKIP = {"schema", "w_txn", "load_turns_raw", "server_start", "server_ready", "server_stopped",
        "templates", "table_dump"}


def cut(value, limit=600):
    text = json.dumps(value, ensure_ascii=False)
    return text if len(text) <= limit else text[:limit] + f"...<{len(text)}>"


def main():
    path, kinds = sys.argv[1], set(sys.argv[2:])
    for line in open(path, errors="replace"):
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            print("RAW", line.rstrip()[:400])
            continue
        kind = record.get("kind")
        if (kinds and kind not in kinds) or (not kinds and kind in SKIP):
            continue
        fields = {k: v for k, v in record.items() if k not in ("kind", "t")}
        print(kind, " ".join(f"{k}={cut(v)}" for k, v in fields.items()))


if __name__ == "__main__":
    main()
