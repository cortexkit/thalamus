#!/usr/bin/env python3
"""Capture Claude Code resume fixtures and measure them against a loopback model."""

import argparse
import hashlib
import json
import os
import re
import selectors
import signal
import stat
import subprocess
import statistics
import time
from contextlib import contextmanager
from itertools import chain
from pathlib import Path

import loopback
from generate import Conversation, Seed, ident
from journal_checks import experiment as journal_experiment
from private_output import open_output, private_directory, write_output

MODEL = "claude-haiku-5-5"
MARKER = '<thalamus-marker id="00000000-0000-4000-8000-000000000001" checkpoint="4"/>'


def encoded(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class Launch:
    def __init__(self, binary, run, project, loop, seed=False):
        self.run = run
        self.project = project
        self.config = run / "config"
        home = run / "home"
        self.env = {
            "PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": str(home),
            "XDG_CONFIG_HOME": str(home / ".config"), "XDG_DATA_HOME": str(home / ".local/share"),
            "XDG_STATE_HOME": str(home / ".local/state"), "XDG_CACHE_HOME": str(home / ".cache"),
            "TMPDIR": str(run / "tmp"), "CLAUDE_CONFIG_DIR": str(self.config),
            "DISABLE_AUTO_COMPACT": "1", "CLAUDE_CODE_ELEGANT_MEADOW": "1",
            "DISABLE_AUTOUPDATER": "1", "DISABLE_TELEMETRY": "1", "DISABLE_ERROR_REPORTING": "1",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
            "CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH": "1000000",
            "ANTHROPIC_API_KEY": "sk-ant-standin-dummy-key-0000000000000000",
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{loop.server_port}",
        }
        for key in ("HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME",
                    "TMPDIR", "CLAUDE_CONFIG_DIR"):
            Path(self.env[key]).mkdir(parents=True, exist_ok=True)
        mcp = {"mcpServers": {}}
        if seed:
            mcp["mcpServers"]["thalamus"] = {
                "type": "stdio", "command": "python3", "args": [str(loopback.SPIKE / "mcp_stub.py")],
            }
        mcp_file = run / "mcp.json"
        write_output(mcp_file, encoded(mcp))
        system_file = run / "system.txt"
        write_output(system_file, b"This session contains only synthetic data for a resume measurement.")
        self.rss_file = run / "time.txt"
        write_output(self.rss_file, b"")
        self.args = [
            "/usr/bin/time", "-v", "-o", str(self.rss_file), str(binary), "-p",
            "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
            "--tools", "", "--strict-mcp-config", "--setting-sources", "",
            "--mcp-config", str(mcp_file), "--system-prompt-file", str(system_file),
            "--permission-mode", "dontAsk", "--model", MODEL,
        ]
        if seed:
            self.args += ["--allowedTools", loopback.TOOL]

    @contextmanager
    def process(self, session, resume):
        args = self.args + ["--resume" if resume else "--session-id", session]
        with open_output(self.run / "stderr.txt") as stderr:
            start = time.monotonic_ns()
            child = subprocess.Popen(args, cwd=self.project, env=self.env, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=stderr, start_new_session=True)
            assert child.stdin is not None and child.stdout is not None
            try:
                yield child, start
            finally:
                if child.poll() is None:
                    try:
                        os.killpg(child.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    child.wait()
                child.stdin.close()
                child.stdout.close()


def prompt(text):
    return encoded({"type": "user", "message": {"role": "user", "content": text},
                    "parent_tool_use_id": None, "session_id": "", "uuid": ident()}) + b"\n"


def result(events):
    turns = [event for event in events if event.get("type") == "result"]
    if not turns or turns[-1].get("is_error") or turns[-1].get("subtype") != "success":
        raise RuntimeError(f"Claude Code did not return success: {str(events[-3:])[:2000]}")


def seed_turn(child, selector, buffer, transcript, text):
    child.stdin.write(prompt(text))
    child.stdin.flush()
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        while b"\n" in buffer:
            line, _, rest = buffer.partition(b"\n")
            buffer[:] = rest
            transcript.write(line + b"\n")
            event = json.loads(line)
            if event.get("type") == "result":
                result([event])
                return
        if not selector.select(max(0, deadline - time.monotonic())):
            break
        data = os.read(child.stdout.fileno(), 65536)
        if not data:
            raise RuntimeError(f"seed process reached EOF on {text}")
        buffer.extend(data)
    raise TimeoutError(f"seed process timed out on {text}")


def capture(binary, root, project):
    run = root / "capture"
    run.mkdir()
    session = ident()
    with loopback.serve(seed=True) as server:
        launch = Launch(binary, run, project, server, seed=True)
        with launch.process(session, resume=False) as (child, _), selectors.DefaultSelector() as selector:
            assert child.stdin is not None and child.stdout is not None
            selector.register(child.stdout, selectors.EVENT_READ)
            buffer = bytearray()
            with open_output(run / "stdout.jsonl") as transcript:
                for text in (loopback.SEED_TOOL, "SEED-BEFORE", f"/compact {MARKER}",
                             "SEED-TAIL-1", "SEED-TAIL-2"):
                    seed_turn(child, selector, buffer, transcript, text)
                child.stdin.close()
                if child.wait(timeout=30):
                    raise RuntimeError(f"seed exited {child.returncode}")
                transcript.write(buffer)
                transcript.write(child.stdout.read())
        write_output(run / "requests.json", encoded(server.requests) + b"\n")
    [original] = launch.config.glob(f"projects/*/{session}.jsonl")
    target = run / "observed.jsonl"
    write_output(target, original.read_bytes())
    write_output(run / "seed.json", encoded({"project_dir": original.parent.name, "session": session}) + b"\n")
    print(f"Observed session: {target}", flush=True)
    for line in target.read_bytes().splitlines():
        row = json.loads(line)
        blocks = row.get("message", {}).get("content")
        shape = [b["type"] for b in blocks] if isinstance(blocks, list) else "text" if blocks else ""
        print(row.get("type"), row.get("subtype", ""), shape, flush=True)


def write_rows(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open_output(path) as stream:
        for row in rows:
            stream.write(row if isinstance(row, bytes) else encoded(row) + b"\n")


def fingerprint(path, original_size):
    digest, first90 = hashlib.sha256(), hashlib.sha256()
    left = original_size * 9 // 10
    with path.open("rb") as stream:
        stat = os.fstat(stream.fileno())
        remaining = original_size
        while remaining:
            chunk = stream.read(min(remaining, 1024 * 1024))
            if not chunk:
                break
            digest.update(chunk)
            if left:
                first90.update(chunk[:left])
                left = max(0, left - len(chunk))
            remaining -= len(chunk)
    return {"bytes": stat.st_size, "mtime_ns": stat.st_mtime_ns, "device": stat.st_dev,
            "inode": stat.st_ino, "first90_sha256": first90.hexdigest(),
            "old_prefix_sha256": digest.hexdigest(), "old_prefix_bytes": original_size - remaining}


def resume(launch, server, session):
    with launch.process(session, resume=True) as (child, start):
        stdout, _ = child.communicate(prompt(loopback.RESUME), timeout=180)
    write_output(launch.run / "stdout.jsonl", stdout)
    write_output(launch.run / "requests.json", encoded(server.requests) + b"\n")
    events = [json.loads(line) for line in stdout.splitlines()]
    result(events)
    if child.returncode:
        raise RuntimeError(f"Claude Code exited {child.returncode}")
    if not server.requests or "messages" not in server.requests[0]:
        raise RuntimeError(f"no complete first model request; observed {str(server.requests)[:500]}")
    first = server.requests[0]
    rss = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", launch.rss_file.read_text())
    if rss is None:
        raise RuntimeError(f"GNU time did not report peak RSS in {launch.rss_file}")
    return {
        "header_ms": round((first["headers_ns"] - start) / 1e6, 3),
        "body_ms": round((first["body_ns"] - start) / 1e6, 3),
        "peak_rss_kib": int(rss[1]), "request_bytes": first["bytes"],
        "request_messages": len(first["messages"]),
    }, first


def check_context(first, tail_count):
    conversation = encoded(first["messages"]).decode("utf-8")
    wire = encoded(first["body"]).decode("utf-8")
    if loopback.PRE in wire:
        raise RuntimeError("first request included pre-boundary history")
    for token in (loopback.SUMMARY, *(f"{loopback.TAIL}{i:03d}" for i in range(tail_count)), loopback.RESUME):
        if conversation.count(token) != 1:
            raise RuntimeError(f"first request did not include exactly one copy of {token!r}")


def summarize(trials):
    return {key: {"median": statistics.median(run[key] for run in trials),
                  "max": max(run[key] for run in trials)}
            for key in ("header_ms", "body_ms", "peak_rss_kib", "request_bytes", "request_messages")}


def session_path(launch, seed_meta, session):
    return launch.config / "projects" / seed_meta["project_dir"] / f"{session}.jsonl"


def trial(binary, root, project, seed, seed_meta, label, rows, realistic):
    run = root / label
    run.mkdir()
    session = ident()
    with loopback.serve() as server:
        launch = Launch(binary, run, project, server)
        path = session_path(launch, seed_meta, session)
        conversation = Conversation(seed, session, path)
        write_rows(path, chain(conversation.before_boundary(rows, realistic), conversation.after_boundary(50)))
        original_size = path.stat().st_size
        before = fingerprint(path, original_size)
        try:
            metrics, first = resume(launch, server, session)
            check_context(first, 50)
        finally:
            after = fingerprint(path, original_size)
            print(f"{label}: rows={rows} file={original_size} -> {after['bytes']} B", flush=True)
            # Keep only the evidence needed to rerun or audit; the transcript is generated data.
            path.unlink()
    metrics.update(before=before, after=after, generated=dict(conversation.stats), label=label)
    metrics["append_only_observed"] = (
        before["inode"] == after["inode"] and before["device"] == after["device"]
        and before["old_prefix_sha256"] == after["old_prefix_sha256"] and before["bytes"] < after["bytes"]
    )
    print(json.dumps({key: value for key, value in metrics.items() if not isinstance(value, dict)}), flush=True)
    return metrics


def measurements(binary, root, project, seed, seed_meta, selected):
    rows_by_case = {"10k": (10000, False), "60k": (60000, False),
                    "180k": (180000, False), "180k-large": (180000, True)}
    cases = {}
    for label in selected or rows_by_case:
        count, realistic = rows_by_case[label]
        preflight = trial(binary, root, project, seed, seed_meta, f"{label}-preflight", count, realistic)
        runs = [trial(binary, root, project, seed, seed_meta, f"{label}-{index}", count, realistic)
                for index in range(1, 4)]
        cases[label] = {"preflight": preflight, "trials": runs, "summary": summarize(runs)}
        write_output(root / "measurements.json", (json.dumps(cases, indent=2) + "\n").encode())


def journal_resume(binary, root, project, seed_meta, label, rows, session):
    run = root / label
    run.mkdir()
    with loopback.serve() as server:
        launch = Launch(binary, run, project, server, seed=True)
        path = session_path(launch, seed_meta, session)
        write_rows(path, rows)
        original_size = path.stat().st_size
        metrics, first = resume(launch, server, session)
    suffix = path.read_bytes()[original_size:]
    write_output(run / "appended.jsonl", suffix)
    metrics["appended_requests"] = [
        {"id": row["id"], "base": row.get("base"), "keep": row["keep"], "tail_count": len(row["tail"])}
        for row in (json.loads(line) for line in suffix.splitlines()) if row["type"] == "api-request"
    ]
    return metrics, first


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--claude", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("mode", choices=["capture", "measure", "journal", "all"])
    parser.add_argument("--case", action="append", choices=["10k", "60k", "180k", "180k-large"])
    args = parser.parse_args()
    # Claude Code and GNU time also create files inside the output root.
    os.umask(stat.S_IRWXG | stat.S_IRWXO)
    root = args.out.absolute()
    private_directory(root)
    root = root.resolve()
    project = root / "project"
    private_directory(project)
    binary = args.claude.resolve()
    if not (root / "capture" / "observed.jsonl").exists():
        capture(binary, root, project)
    if args.mode == "capture":
        return
    seed = Seed(root / "capture" / "observed.jsonl")
    seed_meta = json.loads((root / "capture" / "seed.json").read_bytes())
    if args.mode in ("journal", "all"):
        def resume_fixture(label, rows, session):
            return journal_resume(binary, root, project, seed_meta, label, rows, session)
        journal_experiment(root, seed, seed_meta, resume_fixture)
    if args.mode in ("measure", "all"):
        measurements(binary, root, project, seed, seed_meta, args.case)


if __name__ == "__main__":
    main()
