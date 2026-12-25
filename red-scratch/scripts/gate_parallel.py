#!/usr/bin/env python3
"""Fixed-folder Linux gate jobs and fail-closed aggregation of their pass lines."""

import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time


# Keep Cargo-list probes with the workspace tests whose executables they inspect.
# The two networked parts fetch the daemon's crates or exact-pinned npm packages.
# Memory is GiB: measured 8-vCPU Rust jobs peak below 9, so reserve only that much.
# start-gap also builds and checks the release binary, so it gets a full Rust job's share.
PARTS = (
    ("lint", 8, 9, False),
    ("tests", 8, 9, False),
    ("start-gap", 8, 9, False),
    ("daemon", 8, 9, True),
    ("plugins", 2, 3, True),
)
NAMES = tuple(part[0] for part in PARTS)
# Seconds a part may wait for a server. The runner's own default, half an hour, is too
# short when the build servers are full.
QUEUE_WAIT = 7200


def git(*args, cwd=None):
    return subprocess.check_output(["git", *args], cwd=cwd, text=True,
                                   stderr=subprocess.PIPE).strip()


def preflight(sha, root, subconscious, repo):
    """Inspect every destination before creating or checking out any worktree."""
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("commit must be a full lowercase 40-character SHA")
    for path in (root, subconscious, repo):
        if "\n" in str(path) or "\r" in str(path):
            raise ValueError("paths must not contain newlines")
    repo = Path(repo).resolve()
    if git("rev-parse", "--verify", sha + "^{commit}", cwd=repo) != sha:
        raise ValueError("SHA must name a commit, not a tag object")
    # A commit without the part-aware script cannot produce valid part evidence.
    script = git("show", sha + ":scripts/gate.sh", cwd=repo)
    if "GATE_PART_OK" not in script:
        raise ValueError("commit does not contain the part-aware scripts/gate.sh")
    common = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir", cwd=repo)).resolve()
    source = Path(subconscious).resolve()
    if not source.is_dir() or Path(git("rev-parse", "--show-toplevel", cwd=source)).resolve() != source:
        raise ValueError("subconscious must name a git checkout root")
    root = Path(root).resolve()
    if root.exists() and not root.is_dir():
        raise ValueError(f"part root is not a directory: {root}")
    for part in NAMES:
        path = root / f"thalamus-gatepart-{part}"
        if not os.path.lexists(path):
            continue
        if path.is_symlink() or not path.is_dir() or path == repo:
            raise ValueError(f"not a reusable part worktree: {path}")
        if Path(git("rev-parse", "--show-toplevel", cwd=path)).resolve() != path:
            raise ValueError(f"not a git worktree root: {path}")
        actual = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir", cwd=path)).resolve()
        if actual != common:
            raise ValueError(f"worktree belongs to a different repository: {path}")
        if git("branch", "--show-current", cwd=path):
            raise ValueError(f"part worktree must be detached: {path}")
        if git("status", "--porcelain", "--untracked-files=no", cwd=path):
            raise ValueError(f"worktree has tracked changes: {path}")
        untracked = git("ls-files", "--others", cwd=path).splitlines()
        target = git("ls-tree", "-r", "--name-only", sha, cwd=repo).splitlines()
        if any(a == b or a.startswith(b + "/") or b.startswith(a + "/")
               for a in untracked for b in target):
            raise ValueError(f"untracked files would be overwritten: {path}")


def verdict(part, sha, text, job_exit):
    """One exact marker in its own job log is necessary, but not sufficient."""
    errors = []
    if job_exit != 0:
        errors.append(f"job failed (exit {job_exit})")
    markers = [line for line in text.splitlines() if line.startswith("GATE_PART_OK")]
    expected = f"GATE_PART_OK {part} {sha}"
    if markers != [expected]:
        errors.append(f"expected exactly one '{expected}'; found {markers!r}")
    if any(line.startswith("LINUX_GATE_OK") for line in text.splitlines()):
        errors.append("part printed a whole-gate pass line")
    return errors


def summarize(results, sha):
    errors = []
    for part in NAMES:
        if part not in results:
            errors.append(f"{part}: missing result")
            continue
        text, status = results[part]
        errors.extend(f"{part}: {error}" for error in verdict(part, sha, text, status))
    errors.extend(f"{part}: unknown part" for part in results if part not in NAMES)
    return errors


def run(sha, subconscious, root):
    started = time.monotonic()
    repo = Path(__file__).resolve().parent.parent
    for executable in ("git", "ck"):
        if not shutil.which(executable):
            raise ValueError(f"required command not found: {executable}")
    preflight(sha, root, subconscious, repo)
    root, subconscious = Path(root).resolve(), Path(subconscious).resolve()
    root.mkdir(parents=True, exist_ok=True)
    worktrees = {}
    for part in NAMES:
        path = root / f"thalamus-gatepart-{part}"
        command = (["git", "-C", str(path), "checkout", "--detach", sha] if path.exists()
                   else ["git", "worktree", "add", "--detach", str(path), sha])
        subprocess.run(command, cwd=repo, check=True)
        worktrees[part] = path
    # Logs survive builds and stay private; fixed worktree paths, not these log
    # directories, are the build server's cache identity.
    log_root = worktrees["lint"] / ".cortexkit" / "gate-logs"
    log_root.mkdir(parents=True, exist_ok=True)
    logs = Path(tempfile.mkdtemp(prefix=sha[:12] + "-", dir=log_root))
    print(f"Gate part logs: {logs}", flush=True)
    jobs, results = {}, {}
    try:
        for part, cpus, memory, network in PARTS:
            log = logs / f"{part}.log"
            command = ["ck", "motor", "run", "--vcpus", str(cpus), "--memory", str(memory),
                       "--timeout", "3600", "--queue-wait", str(QUEUE_WAIT),
                       "--cwd", str(worktrees[part])]
            # A part without a network can also run on the runner's overflow machines.
            command.append("--net" if network else "--allow-spill")
            if part == "daemon":
                command += ["--sibling", str(subconscious)]
            sibling = "../" + subconscious.name
            inner = shlex.join(["bash", "scripts/gate.sh", sha, sibling, part])
            command += ["--", inner]
            print(f"Submitting {part}: {cpus} vCPUs, {memory} GiB; log: {log}", flush=True)
            with log.open("w") as output:
                try:
                    jobs[part] = (subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT),
                                  time.monotonic())
                except OSError as error:
                    output.write(f"submission failed: {error}\n")
                    output.flush()
                    results[part] = (log.read_text(), 204)
        # Poll only to record completion times, not to stop on the first failure.
        while jobs:
            for part, (job, submitted) in list(jobs.items()):
                status = job.poll()
                if status is None:
                    continue
                elapsed = time.monotonic() - submitted
                log = logs / f"{part}.log"
                results[part] = (log.read_text(errors="replace"), status)
                (logs / f"{part}.exit").write_text(str(status) + "\n")
                (logs / f"{part}.seconds").write_text(f"{elapsed:.1f}\n")
                label = "FAILED" if verdict(part, sha, *results[part]) else "passed"
                print(f"{part}: {label}, exit {status}, {elapsed:.1f} s; log: {log}", flush=True)
                del jobs[part]
            if jobs:
                time.sleep(0.2)
    finally:
        # ck handles SIGINT by cancelling its remote job and waiting for its result.
        # Even an interrupted launcher must not leave submissions running unseen.
        for job, _ in jobs.values():
            job.send_signal(signal.SIGINT)
        for job, _ in jobs.values():
            job.wait()
    errors = summarize(results, sha)
    print(f"Parallel gate wall time: {time.monotonic() - started:.1f} s", flush=True)
    if errors:
        for error in errors:
            print(f"FAILED part {error}", flush=True)
        return 1
    print(f"LINUX_GATE_OK {sha}", flush=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(run(*sys.argv[1:]))
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        print(f"gate-parallel: {error}", file=sys.stderr)
        raise SystemExit(1)
