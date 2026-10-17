#!/usr/bin/env python3
"""Compare the requested build's normalized SQLite DDL against v1.18.35, read-only."""
import argparse
import json
from pathlib import Path
import subprocess


def compare(source, output):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(source), *args], text=True)

    status = git("status", "--porcelain", "--untracked-files=no")
    if status:
        raise RuntimeError("source has tracked edits; HEAD citations would not identify the measured code")
    baseline = json.loads(git("show", "v1.18.35:packages/core/schema.json"))
    current = json.loads(git("show", "HEAD:packages/core/schema.json"))
    result = {"source_head": git("rev-parse", "HEAD").strip(), "describe": git("describe", "--tags", "--always").strip(),
              "base_tag": "v1.18.35", "removed_ddl": [item for item in baseline["ddl"] if item not in current["ddl"]],
              "added_ddl": [item for item in current["ddl"] if item not in baseline["ddl"]],
              "schema_files_changed": git("diff", "--name-only", "v1.18.35..HEAD", "--", "packages/core/schema.json",
                                           "packages/core/src/database/", "packages/core/src/session/sql.ts",
                                           "packages/core/src/session/run-lease.sql.ts").splitlines()}
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2) + "\n")
    diff_path = output.with_suffix(".diff")
    diff_path.write_text(git("diff", "v1.18.35..HEAD", "--", "packages/core/schema.json",
                             "packages/core/src/database/", "packages/core/src/session/sql.ts",
                             "packages/core/src/session/run-lease.sql.ts"))
    print(json.dumps({"output": str(output), "diff": str(diff_path), "head": result["source_head"],
                      "added_ddl_entities": len(result["added_ddl"]), "removed_ddl_entities": len(result["removed_ddl"])}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    arguments = parser.parse_args()
    compare(arguments.source, arguments.output)
