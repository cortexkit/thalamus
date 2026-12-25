#!/usr/bin/env python3
"""List published inputs or measure one source version in a new scratch directory."""

import argparse
import json
import signal
import traceback
from pathlib import Path

from common import versions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=("oc", "pi"))
    parser.add_argument("version", help="a source release, or 'list'")
    parser.add_argument("--scratch", type=Path, default=Path("target/scratch/import-versions"))
    args = parser.parse_args()
    if args.version == "list":
        print(*versions(args.host), sep="\n")
        return
    # Check before interpolating the version into a directory or registry URL.
    if any(not p.isascii() or not p.isdecimal() for p in args.version.split(".")) or args.version.count(".") != 2:
        parser.error("a release must be MAJOR.MINOR.PATCH")
    from importlib import import_module

    def deadline(_signal, _frame):
        raise TimeoutError("20-minute per-release deadline")

    signal.signal(signal.SIGALRM, deadline)
    signal.alarm(20 * 60)
    scratch = args.scratch.resolve()
    cache = scratch / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    root = scratch / (args.host + "-" + args.version)
    root.mkdir()
    try:
        result = import_module("opencode" if args.host == "oc" else "pi").run(args.version, root, cache)
    except Exception as error:
        result = {"source": args.version, "outcome": "not finished", "error": str(error)}
        (root / "probe-error.log").write_text(traceback.format_exc())
    print(json.dumps(result), flush=True)
    (root / "result.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
