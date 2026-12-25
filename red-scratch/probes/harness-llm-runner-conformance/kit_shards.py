#!/usr/bin/env python3
"""Inventory, evidence transport and fail-closed decisions for kit-shards.sh."""

import collections
import json
import os
from pathlib import Path
import re
import subprocess
import sys


CASE = r"[A-Za-z_][A-Za-z_0-9]*"
PACKET = "KIT_SHARD_EVIDENCE "
HOSTS = ("opencode2", "claude-code", "pi")
OUTCOMES = ("PASS", "FAIL", "SKIP", "N/A")
# Cases that replace the module with a crash on purpose (`RestartMode::Crash`, in
# tests/support/plan_mid_run.rs), so the daemon logs one abnormal exit each run.
DELIBERATE_CRASH_CASES = ("plan_mid_run_apply_restart",)


def inventory(text):
    """Check the catalogue's declared length, not just the rows we recognized."""
    counts = re.findall(r"^Published kit [^\n]+: (\d+) cases\.", text, re.M)
    names = re.findall(r"^\| `(" + CASE + r")` \|", text, re.M)
    if len(counts) != 1 or not names or len(names) != int(counts[0]):
        raise ValueError("inventory is missing, incomplete or has an unknown format")
    if len(names) != len(set(names)):
        raise ValueError("inventory contains duplicate cases")
    return names


def split_cases(names, shards):
    if not names or len(names) != len(set(names)):
        raise ValueError("case list must be nonempty and unique")
    if not 1 <= shards <= len(names):
        raise ValueError("shards must be between 1 and the number of kit cases")
    return [names[index::shards] for index in range(shards)]


def known_gaps(text, host="opencode2"):
    """The known gaps of a run on `host`. A name written `<host>:<case>` counts for that
    host alone."""
    gaps = {}
    seen = set()
    for number, line in enumerate(text.splitlines(), 1):
        name, separator, reason = line.partition("#")
        name = name.strip()
        if not name:
            continue
        only, _, case = name.rpartition(":")
        if (only not in ("", *HOSTS) or not re.fullmatch(CASE, case)
                or not separator or not reason.strip()):
            raise ValueError(f"known gaps line {number}: expected [host:]case # reason")
        if {name, case} & seen or (not only and any(
                f"{other}:{case}" in seen for other in HOSTS)):
            raise ValueError(f"duplicate known gap: {name}")
        seen.add(name)
        if only in ("", host):
            gaps[case] = reason.strip()
    return gaps


def parse_report(text):
    if not isinstance(text, str):
        raise ValueError("report is not text")
    rows = []
    for line in text.splitlines():
        fields = line.split(None, 1)
        if not fields or fields[0] not in OUTCOMES:
            continue
        match = re.fullmatch(r"(PASS|FAIL|SKIP|N/A)\s+(" + CASE + r")(?::.*|\s+.*)?", line)
        if not match:
            raise ValueError(f"malformed report line: {line}")
        rows.append((match[2], match[1], line))
    if not rows:
        raise ValueError("report contains no case results")
    return rows


def parse_packet(text):
    packets = [line[len(PACKET):] for line in text.splitlines() if line.startswith(PACKET)]
    if len(packets) != 1:
        raise ValueError(f"expected one evidence packet, got {len(packets)}")
    packet = json.loads(packets[0])
    if not isinstance(packet, dict):
        raise ValueError("evidence packet is not an object")
    return packet


def decide(names, assignments, gaps, shards, sha):
    """Return printable summaries and all failures; never discard duplicate rows."""
    errors = []
    summaries = []
    executed = collections.Counter()
    for name in sorted(set(gaps) - set(names)):
        errors.append(f"known gap is not in the inventory: {name}")
    for index, (assigned, shard) in enumerate(zip(assignments, shards), 1):
        label = f"shard {index}"
        summaries.append(f"{label}: commit {shard.get('commit', 'unavailable')}")
        try:
            if shard.get("job_exit") != 0:
                errors.append(f"{label}: job failed (exit {shard.get('job_exit', 'missing')})")
            if shard.get("commit") != sha:
                errors.append(f"{label}: commit does not match {sha}")
            rows = parse_report(shard["report"])
            counts = collections.Counter(row[1] for row in rows)
            summaries.append(f"{label}: cases executed {len(rows)}; " + ", ".join(
                f"{counts[outcome]} {outcome}" for outcome in OUTCOMES))
            for name, outcome, line in rows:
                executed[name] += 1
                if outcome in ("FAIL", "SKIP"):
                    summaries.append(f"{label}: {line}")
                if outcome == "FAIL" and name not in gaps:
                    errors.append(f"{label}: unknown failure: {name}")
                if outcome == "PASS" and name in gaps:
                    errors.append(f"{label}: {name}: no longer a gap, remove it")
            actual = collections.Counter(row[0] for row in rows)
            if actual != collections.Counter(assigned):
                errors.append(f"{label}: report cases do not match its assigned cases")
            abnormal = shard["abnormal_exits"]
            summaries.append(f"{label}: abnormal module exits {abnormal}")
            if type(abnormal) is not int or abnormal != 0:
                errors.append(f"{label}: abnormal module exits must be 0")
            if shard["cases_executed"] != len(rows):
                errors.append(f"{label}: FILTERED_KIT_CASES_EXECUTED disagrees with report")
            # A known case failure makes filtered-kit exit 1. Other exits, or a
            # missing final marker, can mean a build, preflight or teardown failed.
            expected = "failed" if counts["FAIL"] else "passed"
            if (shard["filtered_exit"] != (1 if counts["FAIL"] else 0)
                    or shard["filtered_result"] != expected
                    or shard["suite_exit"] not in (0, 101)):
                errors.append(f"{label}: filtered runner did not complete normally")
        except (KeyError, TypeError, ValueError) as error:
            errors.append(f"{label}: missing or invalid evidence: {error}")
    if len(shards) != len(assignments):
        errors.append("not every shard produced a result")
    for name in sorted(set(names) - set(executed)):
        errors.append(f"case missing from every shard: {name}")
    for name, count in sorted(executed.items()):
        if name not in names:
            errors.append(f"case not in inventory: {name}")
        if count != 1:
            errors.append(f"case run {count} times: {name}")
    return summaries, errors + kill_rule(names, shards)


def kill_rule(names, shards):
    """The kit's whole-suite rule, applied to the shards together.

    The kit passes a run only when at least one crash case killed a real process. A
    shard whose crash cases are all skipped has no such case, and its own runner excuses
    that, so the rule is checked here over every shard: some crash case must have passed
    somewhere. Without it, a kit split so that no crash case can run would pass.
    """
    if not any(name.startswith("crash_at_") for name in names):
        return []
    for shard in shards:
        try:
            rows = parse_report(shard["report"])
        except (KeyError, TypeError, ValueError):
            continue
        if any(name.startswith("crash_at_") and outcome == "PASS" for name, outcome, _ in rows):
            return []
    return ["no crash case passed in any shard: the kit needs at least one kill of a real process"]


def git(*args, cwd=None):
    return subprocess.check_output(["git", *args], cwd=cwd, text=True).strip()


def preflight(sha, shards, root, subconscious, gaps_path):
    if not re.fullmatch(r"[0-9a-fA-F]{40}", sha):
        raise ValueError("commit must be a full 40-character SHA")
    if git("rev-parse", "--verify", sha + "^{commit}").lower() != sha.lower():
        raise ValueError("SHA must name a commit, not a tag object")
    if not re.fullmatch(r"[1-9][0-9]*", shards) or int(shards) > sys.maxsize:
        raise ValueError("shards must be a positive integer")
    known_gaps(Path(gaps_path).read_text())
    repo = Path(git("rev-parse", "--show-toplevel")).resolve()
    common = Path(git("rev-parse", "--git-common-dir")).resolve()
    for path in (root, subconscious, str(repo)):
        if "\n" in path or "\r" in path:
            raise ValueError("paths must not contain newlines")
    source = Path(subconscious).resolve()
    if not source.is_dir() or Path(git("rev-parse", "--show-toplevel", cwd=source)).resolve() != source:
        raise ValueError("KIT_SUBCONSCIOUS_CHECKOUT must name a git checkout")
    for index in range(1, int(shards) + 1):
        path = Path(root).resolve() / f"thalamus-kitshard-{index}"
        if not os.path.lexists(path):
            continue
        if path.is_symlink() or not path.is_dir() or path == repo:
            raise ValueError(f"not a reusable shard worktree: {path}")
        if Path(git("rev-parse", "--show-toplevel", cwd=path)).resolve() != path:
            raise ValueError(f"not a git worktree root: {path}")
        actual_common = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir", cwd=path))
        if actual_common.resolve() != common:
            raise ValueError(f"worktree belongs to a different repository: {path}")
        if git("status", "--porcelain", "--untracked-files=no", cwd=path):
            raise ValueError(f"worktree has tracked changes: {path}")


def abnormal_exits(trace):
    """Count module exits the daemon logged as abnormal, leaving out the one kill each
    deliberate-crash case makes itself. A second abnormal exit in such a case still counts."""
    count = 0
    allowed = dict.fromkeys(DELIBERATE_CRASH_CASES, 1)
    for line in trace.splitlines():
        if "exited abnormally" not in line:
            continue
        case = re.search(r"/suite/([^/]+)/", line)
        if case and allowed.get(case.group(1), 0) > 0:
            allowed[case.group(1)] -= 1
            continue
        count += 1
    return count


def collect(evidence, log, filtered_exit):
    root = Path(evidence)
    text = Path(log).read_text(errors="replace")

    def marker(name):
        values = re.findall(r"^" + name + r" (.+)$", text, re.M)
        if len(values) != 1:
            raise ValueError(f"missing or duplicate {name}")
        return values[0]

    packet = {
        "commit": git("rev-parse", "HEAD"),
        "report": (root / "kit-report.txt").read_text(),
        "abnormal_exits": abnormal_exits((root / "cut-trace.log").read_text()),
        "cases_executed": int(marker("FILTERED_KIT_CASES_EXECUTED")),
        "filtered_result": marker("FILTERED_KIT_RESULT"),
        "suite_exit": int(marker("FILTERED_KIT_SUITE_EXIT")),
        "filtered_exit": int(filtered_exit),
    }
    print(PACKET + json.dumps(packet))


def main():
    action, *args = sys.argv[1:]
    if action == "preflight":
        preflight(*args)
    elif action == "split":
        log, shards, destination = args
        names = inventory(Path(log).read_text(errors="replace"))
        assignments = split_cases(names, int(shards))
        root = Path(destination)
        (root / "plan.json").write_text(json.dumps({"cases": names, "shards": assignments}))
        for index, cases in enumerate(assignments, 1):
            (root / f"cases-{index}.txt").write_text(",".join(cases) + "\n")
        print(f"Inventory: {len(names)} unique cases, {shards} round-robin shards")
    elif action == "collect":
        collect(*args)
    elif action == "summarize":
        directory, sha, gaps_path = args
        root = Path(directory)
        plan = json.loads((root / "plan.json").read_text())
        shards = []
        for index in range(1, len(plan["shards"]) + 1):
            try:
                shard = parse_packet((root / f"shard-{index}.log").read_text(errors="replace"))
            except (OSError, ValueError) as error:
                print(f"shard {index}: {error}")
                shard = {}
            shard["job_exit"] = int((root / f"shard-{index}.exit").read_text())
            shards.append(shard)
        summaries, errors = decide(plan["cases"], plan["shards"],
                                   known_gaps(Path(gaps_path).read_text(),
                                              os.environ.get("KIT_HOST") or "opencode2"),
                                   shards, sha)
        print("\n".join(summaries))
        if errors:
            print("\n".join("ERROR: " + error for error in errors))
            return 1
    else:
        raise ValueError(f"unknown command: {action}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"kit-shards: {error}")
