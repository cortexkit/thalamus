#!/usr/bin/env python3
"""Pack step records into one file per recorded session.

usage: pack.py <recorded folder> <output folder> [<largest test to pack, in bytes>]

<recorded folder> is what THALAMUS_STEP_RECORDS_DIR named when the real-host tests ran:
<test label>/<session>/<n>-<at>.json. Each session becomes <label>.<k>.jsonl.gz, a record
per line, with a test's sessions numbered in the order they first rendered. A test whose
records together are larger than the limit is left out and named: the tests that measure
a request's cost on sessions of a thousand messages and more record hundreds of megabytes.

A record can hold the path of the checkout it was recorded in (OpenCode stores a failed
operation's stack trace in its row), and with it the name of whoever recorded. Every home
folder in a record is rewritten to /home/recorder before it is packed.
"""
import gzip
import json
import os
import re
import sys

HOME_FOLDER = re.compile(r"/(?:Users|home)/[A-Za-z0-9._-]+")


def without_home_folders(line: str) -> str:
    return HOME_FOLDER.sub("/home/recorder", line)


def write_packed(path: str, lines: list[str]) -> None:
    with open(path, "wb") as raw:
        # No file name and no time in the header: the same records pack to the same bytes.
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as packed_file:
            packed_file.write(("\n".join(lines) + "\n").encode())


def main() -> int:
    src, out = sys.argv[1], sys.argv[2]
    limit = int(sys.argv[3]) if len(sys.argv) > 3 else 6_000_000
    os.makedirs(out, exist_ok=True)
    packed, left_out = 0, []
    for label in sorted(os.listdir(src)):
        sessions = []
        for session in sorted(os.listdir(os.path.join(src, label))):
            folder = os.path.join(src, label, session)
            # A recorder writes a record as `<name>.json.part` and renames it when it is
            # whole, so a host stopped mid-write leaves a part file that is not a record.
            files = sorted(name for name in os.listdir(folder) if name.endswith(".json"))
            if not files:
                continue
            size = sum(os.path.getsize(os.path.join(folder, name)) for name in files)
            first_at = int(files[0].split("-")[1].split(".")[0])
            sessions.append((first_at, folder, files, size))
        if sum(session[3] for session in sessions) > limit:
            left_out.append(label)
            continue
        for k, (_, folder, files, _) in enumerate(sorted(sessions), 1):
            lines = []
            for name in files:
                with open(os.path.join(folder, name), encoding="utf-8") as record:
                    line = json.dumps(json.load(record), separators=(",", ":"), ensure_ascii=False)
                    lines.append(without_home_folders(line))
            write_packed(os.path.join(out, f"{label}.{k}.jsonl.gz"), lines)
            packed += 1
    print(f"packed {packed} sessions; left out for size: {', '.join(left_out) or 'none'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
