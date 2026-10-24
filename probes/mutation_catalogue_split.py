#!/usr/bin/env python3
"""Compare area catalogues with a supplied single-file catalogue revision.

Requires Python 3.11+. Supply the revision being split explicitly; the probe
does not pin a moving repository's catalogue to an obsolete snapshot.
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parent.parent


def fragment_name(row: dict) -> str:
    files = [row["file"]] if "file" in row else [edit["file"] for edit in row["edits"]]
    owners = set()
    for file in files:
        parts = Path(file).parts
        owner = parts[1].removeprefix("thalamus-") if parts[0] == "crates" else parts[0]
        owners.add(f"{owner}.toml")
    if len(owners) != 1:
        raise ValueError(f"{row['id']}: edits cross area boundaries: {files}")
    return owners.pop()


def field_differences(old: object, new: object, path: str) -> list[str]:
    if type(old) is not type(new):
        return [f"{path}: type changed"]
    if isinstance(old, dict) and isinstance(new, dict):
        changes = []
        for key in sorted(old.keys() | new.keys()):
            if key not in old or key not in new:
                changes.append(f"{path}.{key}: field added or removed")
            else:
                changes.extend(field_differences(old[key], new[key], f"{path}.{key}"))
        return changes
    if isinstance(old, list) and isinstance(new, list):
        if len(old) != len(new):
            return [f"{path}: list length changed"]
        return [change for i, (a, b) in enumerate(zip(old, new))
                for change in field_differences(a, b, f"{path}[{i}]")]
    return [] if old == new else [f"{path}: value changed"]


def indexed(rows: list[dict], label: str) -> dict[str, dict]:
    duplicates = sorted(key for key, count in Counter(row["id"] for row in rows).items() if count > 1)
    if duplicates:
        raise ValueError(f"{label}: duplicate ids: {duplicates}")
    return {row["id"]: row for row in rows}


def compare(baseline: dict, directory: Path) -> list[str]:
    old_rows = baseline.get("control", [])
    old_by_id = indexed(old_rows, "baseline")
    paths = sorted((path for path in directory.iterdir()
                    if path.is_file() and not path.name.startswith(".") and path.suffix == ".toml"),
                   key=lambda path: path.name.encode("utf-8"))
    if not paths:
        raise ValueError(f"{directory}: no visible TOML fragments")
    all_rows = []
    settings = {}
    counts = []
    expected = {}
    for row in old_rows:
        expected.setdefault(fragment_name(row), []).append(row["id"])
    for path in paths:
        fragment = tomllib.loads(path.read_text())
        rows = fragment.get("control", [])
        all_rows.extend(rows)
        for key, value in fragment.items():
            if key == "control":
                continue
            if key in settings:
                raise ValueError(f"{path.name}: repeated shared setting {key}")
            if path.name != "00-settings.toml":
                raise ValueError(f"{path.name}: shared setting {key} belongs in 00-settings.toml")
            settings[key] = value
        ids = [row["id"] for row in rows]
        if ids != expected.get(path.name, []):
            raise ValueError(f"{path.name}: area membership or row order differs from baseline")
        counts.append(f"{path.name}: {len(rows)} rows")
    new_by_id = indexed(all_rows, "fragments")
    if old_by_id.keys() != new_by_id.keys():
        raise ValueError(f"row ids differ: missing={sorted(old_by_id.keys() - new_by_id.keys())}, "
                         f"extra={sorted(new_by_id.keys() - old_by_id.keys())}")
    errors = field_differences({key: value for key, value in baseline.items() if key != "control"},
                               settings, "settings")
    for row_id, row in old_by_id.items():
        errors.extend(field_differences(row, new_by_id[row_id], f"row {row_id}"))
    if errors:
        raise ValueError("\n".join(errors))
    return counts + [f"PASS: {len(old_rows)} rows unchanged field by field; "
                     "identical id sets; no duplicate ids; area order and shared settings preserved"]


def load_baseline(ref: str) -> dict:
    text = subprocess.check_output(["git", "show", f"{ref}:mutations.toml"], cwd=ROOT, text=True)
    return tomllib.loads(text)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, help="revision containing the single catalogue being split")
    parser.add_argument("--directory", type=Path, default=ROOT / "mutations.d")
    args = parser.parse_args()
    try:
        lines = compare(load_baseline(args.baseline), args.directory)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"FAIL: {error}", file=sys.stderr)
        return 1
    print(f"Baseline: {args.baseline}")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
