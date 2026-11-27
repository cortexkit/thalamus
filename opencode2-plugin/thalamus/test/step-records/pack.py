#!/usr/bin/env python3
"""Pack step records into one file per recorded session.

usage: pack.py <recorded folder> <output folder> [<largest test to pack, in bytes>]
               [--repo-root PATH] [--scratch-root PATH]

<recorded folder> is what THALAMUS_STEP_RECORDS_DIR named when the real-host tests ran:
<test label>/<session>/<n>-<at>.json. Each session becomes <label>.<k>.jsonl.gz, a record
per line, with a test's sessions numbered in the order they first rendered. A test whose
records together are larger than the limit is left out and named: the tests that measure
a request's cost on sessions of a thousand messages and more record hundreds of megabytes.

A record can hold paths in hook inputs, stored rows and rendered text, including inside
strings that themselves encode JSON. The packer uses /repo for the checkout and /scratch
for the temporary test directory. Supply the original roots when the recording uses a
layout the packer cannot recognize. Both options can be repeated.
"""
import argparse
from collections.abc import Sequence
import gzip
import json
import os
from pathlib import Path
import re

# The second alternative also recognizes a path after an escaped newline in JSON text.
PATH_START = r"(?:(?<![\w/.-])|(?<=\\[nrt]))"
COMPONENT = r"[\w.@%+~-]+"
PATH_END = r"(?![\w.@%+~-])"
PARENT = rf"{PATH_START}(?:/{COMPONENT})*"
CHECKOUT = re.compile(rf"(?P<root>{PARENT})/(?:opencode2-plugin|pi-extension)/thalamus{PATH_END}")
SCRATCH = re.compile(rf"(?P<root>{PARENT}/(?:thalamus-tests/harness-{COMPONENT}|\.tmp[A-Za-z0-9]{{6}})){PATH_END}")
OTHER_HOME = r"/(?:Users|home)/[A-Za-z0-9._-]+|/motor-home"


def normalize_paths(
    lines: list[str], repo_roots: Sequence[str] = (), scratch_roots: Sequence[str] = ()
) -> list[str]:
    roots = {"/motor-home/tmp": "/scratch"}
    for line in lines:
        for pattern, alias in ((CHECKOUT, "/repo"), (SCRATCH, "/scratch")):
            for match in pattern.finditer(line):
                if root := match["root"]:
                    roots[root] = alias
    roots.update((root, "/repo") for root in repo_roots)
    roots.update((root, "/scratch") for root in scratch_roots)
    # Replace a root in every line, even if only another line shows what kind it is.
    # Prefer a complete checkout/test root over its enclosing directory or home folder.
    prefixes = "|".join(re.escape(root) for root in sorted(roots, key=len, reverse=True))
    pattern = re.compile(rf"{PATH_START}(?:{prefixes}|{OTHER_HOME}){PATH_END}")
    return [pattern.sub(lambda match: roots.get(match[0], "/recorder"), line) for line in lines]


def absolute_root(path: str) -> str:
    root = path.rstrip("/")
    if not root or not root.startswith("/"):
        raise argparse.ArgumentTypeError("expected an absolute root other than /")
    return root


def write_packed(path: str, lines: list[str]) -> None:
    with open(path, "wb") as raw:
        # No file name and no time in the header: the same records pack to the same bytes.
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as packed_file:
            packed_file.write(("\n".join(lines) + "\n").encode())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("src")
    parser.add_argument("out")
    parser.add_argument("limit", nargs="?", type=int, default=6_000_000)
    parser.add_argument("--repo-root", action="append", type=absolute_root, default=[])
    parser.add_argument("--scratch-root", action="append", type=absolute_root, default=[])
    args = parser.parse_args()
    src, out, limit = args.src, args.out, args.limit
    repo_roots = [str(Path(__file__).resolve().parents[4]), *args.repo_root]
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
                    lines.append(line)
            write_packed(
                os.path.join(out, f"{label}.{k}.jsonl.gz"),
                normalize_paths(lines, repo_roots, args.scratch_root),
            )
            packed += 1
    print(f"packed {packed} sessions; left out for size: {', '.join(left_out) or 'none'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
