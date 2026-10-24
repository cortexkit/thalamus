#!/usr/bin/env python3
"""Supervise one Linux job driver; signal only that child, never a process group."""

import argparse
import ctypes
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import selectors
import signal
import subprocess
import sys
import time


MAX_OPENCODE_SERVERS = 24
MAX_DESCENDANT_RSS_BYTES = 16 * 1024**3
MIN_AVAILABLE_MEMORY_BYTES = 16 * 1024**3
POLL_INTERVAL_SECONDS = 5
RESOURCE_CAP_EXIT = 86


@dataclass(frozen=True)
class Process:
    pid: int
    ppid: int
    state: str
    comm: str
    rss_bytes: int


def process_table(proc: Path, page_size: int) -> dict[int, Process]:
    """Read parent links first, without inspecting other jobs' command lines."""
    table = {}
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            # comm can contain spaces and parentheses, so whitespace splitting alone
            # would shift both the parent PID and the RSS field.
            left, right = stat.index("("), stat.rindex(")")
            fields = stat[right + 1 :].split()
            pid = int(entry.name)
            table[pid] = Process(
                pid, int(fields[1]), fields[0], stat[left + 1 : right],
                max(0, int(fields[21])) * page_size,
            )
        except (FileNotFoundError, ProcessLookupError):
            continue
    return table


def descendants(table: dict[int, Process], root: int) -> list[Process]:
    """Follow parent links to root; missing parents/cycles cannot establish ownership."""
    result = []
    for process in table.values():
        parent = process.ppid
        seen = {process.pid}
        while parent != root and parent in table and parent not in seen:
            seen.add(parent)
            parent = table[parent].ppid
        if parent == root and process.pid != root and process.state not in ("Z", "X"):
            result.append(process)
    return result


def sample(root: int, proc: Path = Path("/proc")) -> dict:
    table = process_table(proc, os.sysconf("SC_PAGE_SIZE"))
    if root not in table:
        raise RuntimeError("watchdog root is absent from proc")
    owned = descendants(table, root)
    servers = []
    largest = []
    for process in owned:
        try:
            argv = (proc / str(process.pid) / "cmdline").read_bytes().split(b"\0")
        except (FileNotFoundError, ProcessLookupError):
            continue
        executable = os.fsdecode(argv[0]) if argv else ""
        # Only classify names after the parent walk has proved ownership. Counting
        # clients as well as serve processes is conservative when a binary changes.
        if process.comm == "opencode" or Path(executable).name.startswith("opencode"):
            servers.append(process.pid)
        largest.append({"pid": process.pid, "ppid": process.ppid,
                        "name": process.comm, "rss_bytes": process.rss_bytes})
    meminfo = dict(line.split(":", 1) for line in (proc / "meminfo").read_text().splitlines())
    available = int(meminfo["MemAvailable"].split()[0]) * 1024
    return {"servers": len(servers), "descendants": len(owned),
            "unix_seconds": int(time.time()), "root_pid": root,
            "rss_bytes": sum(p.rss_bytes for p in owned),
            "available_bytes": available,
            "largest": sorted(largest, key=lambda p: p["rss_bytes"], reverse=True)[:5]}


def cap_reasons(measurement: dict) -> list[str]:
    reasons = []
    if measurement["servers"] > MAX_OPENCODE_SERVERS:
        reasons.append("opencode_servers")
    if measurement["rss_bytes"] > MAX_DESCENDANT_RSS_BYTES:
        reasons.append("descendant_rss")
    if measurement["available_bytes"] < MIN_AVAILABLE_MEMORY_BYTES:
        reasons.append("machine_available_memory")
    return reasons


def stop_child(child: subprocess.Popen) -> None:
    """Popen retains our direct child's identity until it is waited/reaped."""
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=POLL_INTERVAL_SECONDS)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


class CaseObserver:
    """Recognize explicit case markers and the runners' uncaptured test output."""

    def __init__(self, fallback: str, emit, measure=None):
        self.current = fallback
        self.emit = emit
        self.measure = measure or (lambda: sample(os.getpid()))
        self.pending = ""
        self.peak = 0

    def record(self, measurement: dict) -> None:
        self.peak = max(self.peak, measurement["servers"])
        self.emit("KIT_SERVER_COUNT", {"case": self.current, **measurement})

    def start(self, case: str) -> None:
        self.current = case
        self.peak = 0
        self.record(self.measure())

    def feed(self, text: str) -> None:
        self.pending += text
        while "\n" in self.pending:
            line, self.pending = self.pending.split("\n", 1)
            self.line(line)
        # libtest and unittest print starts without a newline. Consume only a
        # complete start prefix, never a partially received case name.
        match = re.match(r"test ([^\s]+) \.\.\. |(test_\S+ \([^)]+\)) \.\.\. ", self.pending)
        if match:
            self.start(match[1] or match[2])
            self.pending = self.pending[match.end():]
        self.pending = self.pending[-16384:]

    def line(self, line: str) -> None:
        line = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", line)
        start = re.search(r"KIT_CASE_START (\S+)", line)
        end = re.search(r"KIT_CASE_END (\S+)", line)
        native = re.match(r"test (\S+) \.\.\.|(test_\S+ \([^)]+\)) \.\.\.", line)
        nextest = re.match(r"\s*START\s+\[[^]]*\]\s+(.+)", line)
        if start:
            self.start(start[1])
        elif native:
            self.start(native[1] or native[2])
        elif nextest:
            self.start(nextest[1])
        if end:
            self.record(self.measure())
            self.emit("KIT_CASE_SERVER_PEAK", {"case": end[1], "peak_servers": self.peak})


def supervise(command: list[str], log: Path, case: str) -> int:
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("a", buffering=1) as output:
        at_line_start = True

        def write(text):
            nonlocal at_line_start
            output.write(text)
            sys.stdout.write(text)
            sys.stdout.flush()
            if text:
                at_line_start = text.endswith("\n")

        def emit(event, detail):
            if not at_line_start:
                write("\n")
            write(event + " " + json.dumps(detail, sort_keys=True) + "\n")

        # Servers whose harness crashes must remain in this job's parent tree.
        # Otherwise Linux would reparent them to init and a later sample would
        # lose ownership even though the job still consumes their memory.
        if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
            raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER")
        env = {**os.environ, "KIT_RESOURCE_WATCHDOG_PID": str(os.getpid())}
        child = subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        assert child.stdout is not None
        observer = CaseObserver(case, emit)
        selector = selectors.DefaultSelector()
        selector.register(child.stdout, selectors.EVENT_READ)
        os.set_blocking(child.stdout.fileno(), False)
        next_poll = 0.0

        def interrupted(signum, _frame):
            raise InterruptedError(signum)

        old_handlers = {s: signal.signal(s, interrupted) for s in (signal.SIGTERM, signal.SIGINT)}
        try:
            while True:
                now = time.monotonic()
                if now >= next_poll:
                    measurement = sample(os.getpid())
                    reasons = cap_reasons(measurement)
                    observer.record(measurement)
                    if reasons:
                        emit("KIT_RESOURCE_CAP", {"case": observer.current, "reasons": reasons,
                                                   "child_pid": child.pid, **measurement})
                        stop_child(child)
                        return RESOURCE_CAP_EXIT
                    next_poll = now + POLL_INTERVAL_SECONDS
                for key, _ in selector.select(max(0, next_poll - time.monotonic())):
                    data = os.read(key.fd, 65536)
                    if data:
                        text = data.decode(errors="replace")
                        write(text)
                        observer.feed(text)
                    else:
                        selector.unregister(key.fileobj)
                status = child.poll()
                if status is not None:
                    # Do not wait for EOF: a leaked descendant may still hold
                    # the pipe open after the direct child has already exited.
                    for _ in range(16):
                        try:
                            data = os.read(child.stdout.fileno(), 65536)
                        except BlockingIOError:
                            break
                        if not data:
                            break
                        text = data.decode(errors="replace")
                        write(text)
                        observer.feed(text)
                    return status if status >= 0 else 128 - status
        except InterruptedError as error:
            stop_child(child)
            return 128 + error.args[0]
        except Exception as error:
            # A broken monitor is not permission to run an unbounded real suite.
            try:
                emit("KIT_RESOURCE_CAP", {"case": observer.current, "reasons": ["monitor_error"],
                                           "error": str(error), "child_pid": child.pid})
            finally:
                stop_child(child)
            return RESOURCE_CAP_EXIT
        finally:
            stop_child(child)
            for sig, handler in old_handlers.items():
                signal.signal(sig, handler)
            selector.close()
            child.stdout.close()
            # Reap adopted children that have already exited, without signalling
            # them or waiting for a still-live server. Job teardown owns the rest.
            while True:
                try:
                    if os.waitpid(-1, os.WNOHANG)[0] == 0:
                        break
                except ChildProcessError:
                    break


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", type=Path, required=True)
    parser.add_argument("--case", required=True, help="name used until a test/case starts")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not sys.platform.startswith("linux") or not command:
        parser.error("requires Linux and a command after --")
    if Path(command[0]).name.startswith("opencode"):
        parser.error("supervise the kit/probe driver, not an OpenCode server directly")
    return supervise(command, args.log, args.case)


def guard_entrypoint(entrypoint: str, case: str) -> None:
    """Re-exec a live probe under the same cap when it is used on Linux."""
    if not sys.platform.startswith("linux"):
        return
    if os.environ.get("KIT_RESOURCE_WATCHDOG_PID") == str(os.getppid()):
        return
    evidence = Path(__file__).resolve().parent.parent / ".cortexkit/internal-docs/investigations"
    log = evidence / f"linux-resource-{case}-{time.time_ns()}.log"
    os.execv(sys.executable, [sys.executable, str(Path(__file__).resolve()),
                             "--log", str(log), "--case", case, "--",
                             sys.executable, str(Path(entrypoint).resolve()), *sys.argv[1:]])


if __name__ == "__main__":
    sys.exit(main())
