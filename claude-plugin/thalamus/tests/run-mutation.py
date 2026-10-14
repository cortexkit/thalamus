#!/usr/bin/env python3
"""Run the guarded hook test plus other host tests to detect unrelated failures."""

import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


root = Path(__file__).resolve().parents[1]
expected = "endpoint_errors_fail_closed_before_core_compaction"
if sys.argv[1:] != [expected]:
    raise SystemExit("runner requires the exact guarded hook test name")

# Claude can write generated declarations beside a loaded plugin. A private copy
# keeps test runs out of repository state and the operator's installed plugins.
with tempfile.TemporaryDirectory(prefix="thalamus-hook-proof-") as directory:
    plugin = Path(directory) / "thalamus"
    shutil.copytree(root, plugin)
    binary = os.environ.get("CLAUDE_BIN", "claude")
    version = subprocess.run([binary, "--version"], capture_output=True, text=True, check=True)
    print(version.stdout.strip())
    result = subprocess.run([binary, "plugin", "test", str(plugin)], capture_output=True, text=True)
    output = result.stdout + result.stderr
    print(output, end="")
    rows = re.findall(r"^\((pass|fail)\) (.*?) \[", output, flags=re.MULTILINE)
    names = [name for _, name in rows]
    failures = [name for state, name in rows if state == "fail"]
    if len(rows) != 22 or names.count(expected) != 1 or any(name != expected for name in failures):
        print("named hook proof refused: missing execution or unexpected failing sibling", file=sys.stderr)
        raise SystemExit(126)
    if result.returncode == 0 and not failures:
        raise SystemExit(0)
    if result.returncode == 1 and failures == [expected]:
        raise SystemExit(1)
    print("named hook proof refused: abnormal host exit", file=sys.stderr)
    raise SystemExit(126)
