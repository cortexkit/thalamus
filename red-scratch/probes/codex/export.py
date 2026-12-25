#!/usr/bin/env python3
"""Freeze a synthetic capture and the Codex session log it points to.

This is not a redactor: it drops the parsed HTTP body field but leaves the
other capture data intact. Review the inputs before exporting them.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("capture", type=Path)
parser.add_argument("destination", type=Path)
parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parent / "scratch/source")
args = parser.parse_args()
args.destination.mkdir(parents=True, exist_ok=True)
if any(args.destination.iterdir()):
    parser.error("destination must be empty")
for path in sorted(args.capture.iterdir()):
    if path.is_file() and (path.suffix in (".jsonl", ".json", ".stderr") or path.name.endswith("-help.txt")):
        if path.name == "http.jsonl":
            with (args.destination / path.name).open("w") as target:
                for line in path.read_text().splitlines():
                    entry = json.loads(line)
                    entry.pop("body", None)
                    target.write(json.dumps(entry) + "\n")
        else:
            shutil.copyfile(path, args.destination / path.name)
summary = json.loads((args.capture / "summary.json").read_text())
rollout = Path(summary["checks"]["read"]["result"]["thread"]["path"])
shutil.copyfile(rollout, args.destination / "rollout-sample.jsonl")
revision = subprocess.check_output(["git", "-C", str(args.source), "rev-parse", "HEAD"], text=True).strip()
tag_revision = subprocess.check_output(["git", "-C", str(args.source), "rev-parse", "rust-v0.144.0^{}"], text=True).strip()
if revision != tag_revision:
    raise RuntimeError("source checkout is not the release tag")
manifest = {"source_tag": "rust-v0.144.0", "source_commit": revision,
            "command": "python3 probes/codex/probe.py --scenario all --output " + str(args.capture),
            "files_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                             for p in sorted(args.destination.iterdir())}}
(args.destination / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
print(f"Exported {len(manifest['files_sha256'])} synthetic evidence files; source {revision}")
