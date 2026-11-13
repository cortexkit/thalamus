#!/usr/bin/env python3
"""Synthetic, offline-turn OpenCode import measurements (Python stdlib only)."""

import argparse
import base64
import copy
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import re
from typing import Any, Optional


def emit(kind, **values):
    print(json.dumps({"kind": kind, **values}, ensure_ascii=False, indent=2), flush=True)


def rss(pid):
    try:
        fields = Path(f"/proc/{pid}/status").read_text().splitlines()
        return {line.split(":")[0]: int(line.split()[1]) * 1024
                for line in fields if line.startswith(("VmRSS:", "VmHWM:"))}
    except (FileNotFoundError, ProcessLookupError):
        return {}


def memory_evidence():
    result: dict = {"meminfo": Path("/proc/meminfo").read_text()}
    # cgroup v2 counters distinguish a process OOM kill from application errors.
    result["proc_cgroup"] = Path("/proc/self/cgroup").read_text()
    result["cgroup_mounts"] = [line for line in Path("/proc/self/mountinfo").read_text().splitlines()
                               if "cgroup" in line]
    unified = result["proc_cgroup"].strip().split("::")[-1].lstrip("/")
    for base in (Path("/sys/fs/cgroup"), Path("/sys/fs/cgroup") / unified):
        for name in ("memory.max", "memory.peak", "memory.events", "memory/memory.limit_in_bytes",
                     "memory/memory.max_usage_in_bytes", "memory/memory.oom_control"):
            path = base / name
            if path.exists():
                result[str(path)] = path.read_text().strip()
    proc = subprocess.run(["dmesg", "--level=err,crit,alert,emerg"],
                          capture_output=True, text=True, check=False)
    result["kernel_errors_exit"] = proc.returncode
    result["kernel_oom_records"] = [line for line in proc.stdout.splitlines()
                                    if re.search(r"oom|out of memory|killed process", line, re.I)]
    result["kernel_stderr"] = proc.stderr
    return result


class Server:
    def __init__(self, binary, root, verbose=False):
        self.binary, self.root = str(binary), root
        self.verbose = verbose
        self.root.mkdir(parents=True, exist_ok=True)
        self.password = secrets.token_hex(24)
        self.port = 0
        self.auth = "Basic " + base64.b64encode(
            ("opencode:" + self.password).encode()).decode()
        self.proc: Optional[subprocess.Popen] = None
        self.peak = 0
        self.done = threading.Event()

    def start(self):
        for name in ("home", "config", "data", "state", "cache", "tmp", "work"):
            (self.root / name).mkdir(mode=0o700, exist_ok=True)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("OPENCODE_", "SUBC_", "THALAMUS_BRIDGE_"))
               and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GIT_DIR",
                               "GIT_WORK_TREE", "GIT_COMMON_DIR", "THALAMUS_NATIVE_TOOLS",
                               "THALAMUS_OPENCODE_VERSION", "CLAUSTRUM_SUBC_CONNECTION")}
        for key, folder in (("HOME", "home"), ("XDG_CONFIG_HOME", "config"),
                            ("XDG_DATA_HOME", "data"), ("XDG_STATE_HOME", "state"),
                            ("XDG_CACHE_HOME", "cache"), ("TMPDIR", "tmp")):
            env[key] = str(self.root / folder)
        env.update(OPENCODE_PASSWORD=self.password, SHELL="/bin/sh",
                   OPENCODE_CONFIG=str(self.root / "opencode.json"),
                   OPENCODE_DISABLE_AUTOUPDATE="true", OPENCODE_DISABLE_PROJECT_CONFIG="true",
                   OPENCODE_DISABLE_EXTERNAL_SKILLS="true", OPENCODE_DISABLE_MODELS_FETCH="true")
        (self.root / "opencode.json").write_text(json.dumps({
            "$schema": "https://opencode.ai/config.json", "enabled_providers": []}))
        subprocess.run(["git", "init", "-q", "-b", "main", str(self.root / "work")],
                       env=env, check=True)
        self.logpath = self.root / "server.log"
        self.log = self.logpath.open("ab")
        command = [self.binary, "serve", "--hostname", "127.0.0.1", "--port", "0", "--print-logs"]
        self.done.clear()
        if self.verbose:
            command += ["--log-level", "all"]
        self.proc = subprocess.Popen(command, cwd=self.root / "work", env=env,
                                     stdin=subprocess.DEVNULL, stdout=self.log, stderr=self.log)
        self.thread = threading.Thread(target=self.monitor, daemon=True)
        self.thread.start()
        emit("server_start", command=command, root=str(self.root), pid=self.proc.pid)
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            text = self.logpath.read_text(errors="replace")
            matches = re.findall(r"127\.0\.0\.1:(\d+)", text)
            if matches:
                self.port = int(matches[-1])
                record, value = self.request("GET", "/api/info", timeout=2)
                if record["http"] == 200 and isinstance(value, dict):
                    emit("ready", **record, response=value)
                    return self
            if self.proc.poll() is not None:
                break
            time.sleep(0.1)
        emit("startup_failure", log=self.logpath.read_text(errors="replace"))
        self.stop()
        raise RuntimeError("private server did not become ready")

    def monitor(self):
        assert self.proc is not None
        while not self.done.wait(0.02):
            self.peak = max(self.peak, rss(self.proc.pid).get("VmHWM", 0))

    def stop(self):
        if self.proc is None:
            return
        self.peak = max(self.peak, rss(self.proc.pid).get("VmHWM", 0))
        if self.proc.poll() is None:
            # Never signal a process name or group; only our recorded child PID.
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        self.done.set()
        self.thread.join()
        self.log.close()
        emit("server_stopped", root=str(self.root), pid=self.proc.pid,
             returncode=self.proc.returncode, peak_rss_bytes=self.peak)
        self.proc = None

    def request(self, method, path, body=None, file=None, timeout=600) -> tuple[dict, Any]:
        assert self.proc is not None
        headers = {"Authorization": self.auth, "Content-Type": "application/json"}
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        start = time.monotonic()
        before = rss(os.getpid())
        status, raw, error = None, b"", None
        try:
            if file is not None:
                headers["Content-Length"] = str(file.stat().st_size)
                with file.open("rb") as stream:
                    connection.request(method, path, body=stream, headers=headers)
            else:
                data = None if body is None else json.dumps(body).encode()
                connection.request(method, path, body=data, headers=headers)
            response = connection.getresponse()
            status, raw = response.status, response.read()
        except (OSError, http.client.HTTPException) as exc:
            error = f"{type(exc).__name__}: {exc}"
        finally:
            connection.close()
        record = {"method": method, "path": path, "http": status,
                  "seconds": round(time.monotonic() - start, 6),
                  "response_bytes": len(raw), "error": error,
                  "server_memory": rss(self.proc.pid),
                  "client_memory": rss(os.getpid()), "client_before": before}
        try:
            value = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            value = raw.decode(errors="replace")
        return record, value

    def db(self):
        candidates = list(self.root.rglob("*.db")) + list(self.root.rglob("*.sqlite"))
        emit("db_candidates", paths=[str(p) for p in candidates])
        assert len(candidates) == 1, candidates
        return candidates[0]


def tiny_template(server) -> dict:
    record, created = server.request("POST", "/api/session", {"title": "synthetic template"})
    emit("create", **record, response=created)
    assert record["http"] == 200, created
    info = created["data"]
    info["id"] = "ses_" + secrets.token_hex(16)
    info["title"] = "handwritten synthetic template"
    stamp = 1794500000000
    messages = [
        {"id": "msg_" + secrets.token_hex(16), "type": "user",
         "text": "Synthetic user text", "time": {"created": stamp}},
        {"id": "msg_" + secrets.token_hex(16), "type": "assistant", "agent": "build",
         "model": {"id": "probe", "providerID": "probe", "variant": "default"},
         "time": {"created": stamp + 1, "completed": stamp + 2},
         "content": [{"type": "tool", "id": "call_synthetic", "name": "bash", "executed": False,
                      "state": {"status": "completed", "input": {"command": "not executed"},
                                "content": [{"type": "text", "text": "Synthetic tool result"}],
                                "metadata": {"truncated": False}},
                      "time": {"created": stamp + 1, "ran": stamp + 1, "completed": stamp + 2}}],
         "finish": "tool-calls", "rawFinish": "tool_calls", "cost": 0,
         "tokens": {"input": 1, "output": 1, "reasoning": 0, "cache": {"read": 0, "write": 0}}}]
    body = {"info": info, "messages": messages,
            "location": {"directory": str(server.root / "work")}}
    record, value = server.request("POST", "/api/experimental/session/import", body)
    emit("tiny_import", **record, response=value)
    assert record["http"] == 200, value
    record, exported = server.request("GET", f"/api/experimental/session/{info['id']}/export")
    emit("tiny_export", **record, response=exported)
    assert record["http"] == 200, exported
    return exported["data"]


def payload(template, server, count, profile="realistic", sid=None, start=0):
    info = copy.deepcopy(template["info"])
    info["id"] = sid or "ses_" + secrets.token_hex(16)
    info["title"] = f"synthetic {profile} {count}"
    info["location"] = {"directory": str(server.root / "work")}
    prefix = secrets.token_hex(12)
    path = server.root.parent / f"{prefix}.json"
    sizes = []
    with path.open("wb") as out:
        out.write(b'{"info":' + json.dumps(info, separators=(",", ":")).encode())
        out.write(b',"location":' + json.dumps(info["location"]).encode() + b',"messages":[')
        for offset in range(count):
            index = start + offset
            message = copy.deepcopy(template["messages"][index % 2])
            message["id"] = f"msg_{prefix}{index:08d}"
            stamp = 1794500000000 + index * 10
            message["time"] = {"created": stamp}
            if message["type"] == "assistant":
                message["time"]["completed"] = stamp + 2
                tool = message["content"][0]
                tool["id"] = f"call_{prefix}{index:08d}"
                tool["time"] = {"created": stamp, "ran": stamp + 1, "completed": stamp + 2}
                target = tool["state"]["content"][0]
            else:
                target = message
            target["text"] = ""
            size = 1024 if profile == "realistic" else 700
            if profile == "realistic" and index % 50 == 1:
                size = 200_000
            if profile == "realistic" and index % 200 == 3:
                size = 550_000
            if profile == "single-large" and offset == 1:
                size = 20_000_000
            overhead = len(json.dumps(message, separators=(",", ":")).encode())
            target["text"] = "S" * max(0, size - overhead)
            raw = json.dumps(message, separators=(",", ":")).encode()
            if offset:
                out.write(b",")
            out.write(raw)
            sizes.append(len(raw))
        out.write(b"]}")
    sizes.sort()
    emit("payload", count=count, profile=profile, bytes=path.stat().st_size,
         median_message_bytes=sizes[len(sizes) // 2], max_message_bytes=max(sizes),
         session_id=info["id"], id_prefix=prefix)
    return path, info["id"], prefix


def import_file(server, path, label):
    log_offset = server.logpath.stat().st_size
    record, value = server.request("POST", "/api/experimental/session/import", file=path)
    time.sleep(0.05)
    emit("import_result", label=label, payload_bytes=path.stat().st_size,
         **record, response=value, sampled_server_peak=server.peak,
         log=server.logpath.read_text(errors="replace")[log_offset:][-12000:].splitlines())
    if record["http"] != 200:
        for logfile in server.root.rglob("*"):
            if logfile.is_file() and (logfile.suffix in (".log", ".jsonl") or "log" in logfile.parent.name):
                emit("failure_log", path=str(logfile), lines=logfile.read_text(errors="replace")[-24000:].splitlines())
    return record, value


def routes(server):
    record, spec = server.request("GET", "/openapi.json")
    assert record["http"] == 200 and "paths" in spec, spec
    for path, methods in spec["paths"].items():
        if "session" in path:
            for method, detail in methods.items():
                emit("route", path=path, method=method,
                     operation=detail.get("operationId"), summary=detail.get("summary"),
                     description=detail.get("description"), parameters=detail.get("parameters"),
                     request=detail.get("requestBody"))
    (server.root.parent / "openapi.json").write_text(json.dumps(spec, indent=2))
    return spec


def scale(binary, root, counts, bisect=True):
    results = {}
    def trial(count, profile="realistic"):
        server = Server(binary, root / f"scale-{count}-{profile}", verbose=True)
        try:
            server.start()
            template = tiny_template(server)
            path, sid, prefix = payload(template, server, count, profile)
            record, _ = import_file(server, path, f"{count}-{profile}")
            accepted = record["http"] == 200
            if accepted:
                check, page = server.request("GET", f"/api/session/{sid}/message?limit=2&order=asc")
                assert check["http"] == 200, page
                emit("readback", **check, ids=[m["id"] for m in page["data"]])
            emit("trial_memory", count=count, profile=profile, **memory_evidence())
            path.unlink()
            return accepted
        finally:
            server.stop()
    for count in counts:
        results[count] = trial(count)
    if bisect and not all(results.values()):
        low = max([n for n, ok in results.items() if ok] + [0])
        high = min(n for n, ok in results.items() if not ok and n > low)
        while high - low > 10000:
            middle = (low + high) // 2
            if trial(middle):
                low = middle
            else:
                high = middle
        emit("count_boundary", accepted=low, rejected=high)
        trial(high, "compact")
        trial(10, "single-large")
    emit("scale_summary", results=results)


def verify_pages(server, sid, prefix, count, label, page_size=100):
    cursor, seen, pages = None, 0, 0
    while seen < count:
        path = f"/api/session/{sid}/message?limit={page_size}"
        path += "&order=asc" if cursor is None else "&cursor=" + cursor
        record, value = server.request("GET", path)
        assert record["http"] == 200, (record, value)
        ids = [message["id"] for message in value["data"]]
        expected = [f"msg_{prefix}{index:08d}" for index in range(seen, min(seen + page_size, count))]
        assert ids == expected, (seen, ids[:2], expected[:2])
        seen += len(ids)
        pages += 1
        cursor = value.get("cursor", {}).get("next")
        if seen < count:
            assert cursor, (seen, value.keys())
    emit("verified_pages", label=label, messages=seen, pages=pages,
         first_id=f"msg_{prefix}{0:08d}", last_id=f"msg_{prefix}{count-1:08d}")


def paging_times(server, sid, count):
    # Reach the middle using only server-issued cursors, never fabricated anchors.
    base = f"/api/session/{sid}/message?limit=100"
    record, value = server.request("GET", base + "&order=asc")
    emit("page_timing", page="first", **record, returned=len(value["data"]))
    cursor = value["cursor"]["next"]
    covered = 100
    while covered < count // 2:
        record, value = server.request("GET", base + "&cursor=" + cursor)
        assert record["http"] == 200, value
        covered += len(value["data"])
        cursor = value["cursor"]["next"]
    record, value = server.request("GET", base + "&cursor=" + cursor)
    emit("page_timing", page="middle", offset=covered, **record, returned=len(value["data"]))
    record, value = server.request("GET", base + "&order=desc")
    emit("page_timing", page="newest", **record, returned=len(value["data"]))
    time.sleep(5)
    assert server.proc is not None
    emit("rest_memory", idle_seconds=5, server_memory=rss(server.proc.pid),
         client_memory=rss(os.getpid()))


def copy_session(binary, root):
    a, b = Server(binary, root / "server-a"), Server(binary, root / "server-b")
    try:
        a.start()
        template = tiny_template(a)
        routes(a)
        path, sid, prefix = payload(template, a, 10000)
        record, _ = import_file(a, path, "copy-source-10000")
        assert record["http"] == 200
        verify_pages(a, sid, prefix, 10000, "source")
        # Disjoint additional rows test an append attempt, not duplicate message IDs.
        extra, _, _ = payload(template, a, 2, sid=sid, start=10000)
        record, response = import_file(a, extra, "second-import-same-session")
        assert record["http"] == 409, response
        for method, route in (("POST", f"/api/session/{sid}/message"),
                              ("PUT", f"/api/session/{sid}/message/msg_no_append")):
            record, response = a.request(method, route, template["messages"][0])
            emit("append_attempt", **record, response=response)
        a.stop()
        source = inspect_database(a, "source-10000", sid)
        b.start()
        other = tiny_template(b)
        other_id = other["info"]["id"]
        b.stop()
        inspect_database(b, "destination-before")
        connection = sqlite3.connect(b.db())
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("ATTACH DATABASE ? AS source", (f"file:{source}?mode=ro",))
        copied = {}
        with connection:
            for table, key in (("event_sequence", "aggregate_id"), ("session_v2", "id"),
                               ("session_message", "session_id"), ("session_part", "session_id"),
                               ("event", "aggregate_id")):
                before = connection.total_changes
                connection.execute(f"INSERT INTO main.{table} SELECT * FROM source.{table} WHERE {key}=?", (sid,))
                copied[table] = connection.total_changes - before
        emit("copy_rows", tables=copied, foreign_key_errors=connection.execute("PRAGMA foreign_key_check").fetchall())
        connection.close()
        inspect_database(b, "destination-after-copy", sid)
        b.start()
        record, listing = b.request("GET", "/api/session?limit=100")
        listed = [info["id"] for info in listing["data"]]
        assert sid in listed and other_id in listed, listed
        emit("copy_listed", **record, copied_present=sid in listed, original_present=other_id in listed)
        verify_pages(b, sid, prefix, 10000, "destination")
        later, later_sid, later_prefix = payload(other, b, 4)
        record, _ = import_file(b, later, "later-unrelated-import")
        assert record["http"] == 200
        verify_pages(b, later_sid, later_prefix, 4, "later-import")
        emit("copy_complete", messages=10000)
    finally:
        a.stop()
        b.stop()
        emit("memory_end", **memory_evidence())


def diagnose(binary, root):
    failed = Server(binary, root / "failure", verbose=True)
    try:
        failed.start()
        template = tiny_template(failed)
        path, sid, _ = payload(template, failed, 38437, "compact")
        import_file(failed, path, "verbose-count-failure")
        record, value = failed.request("GET", f"/api/session/{sid}")
        emit("failed_session_readback", **record, response=value)
        emit("failure_files", paths=[str(p.relative_to(failed.root)) for p in failed.root.rglob("*") if p.is_file()])
    finally:
        failed.stop()
    accepted = Server(binary, root / "paging")
    try:
        accepted.start()
        template = tiny_template(accepted)
        path, sid, prefix = payload(template, accepted, 30750)
        record, _ = import_file(accepted, path, "largest-paging")
        assert record["http"] == 200
        paging_times(accepted, sid, 30750)
        verify_pages(accepted, sid, prefix, 30750, "largest-all-pages")
    finally:
        accepted.stop()
        emit("memory_end", **memory_evidence())


def append_routes(binary, root):
    server = Server(binary, root / "append")
    try:
        server.start()
        template = tiny_template(server)
        sid = template["info"]["id"]
        mid = "msg_" + secrets.token_hex(16)
        record, value = server.request("POST", f"/api/session/{sid}/synthetic", {
            "id": mid, "text": "Synthetic append candidate; never execute a turn", "resume": False})
        emit("synthetic_append", **record, response=value, requested_id=mid)
        assert record["http"] == 200, value
        for route in (f"/api/session/{sid}/message?limit=100&order=asc",
                      f"/api/session/{sid}/message/{mid}", f"/api/session/{sid}/inbox"):
            record, value = server.request("GET", route)
            emit("synthetic_append_readback", **record, response=value)
    finally:
        server.stop()
        emit("memory_end", **memory_evidence())


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


def inspect_database(server, label, sid=None):
    assert server.proc is None, "database inspection requires a stopped server"
    original = server.db()
    snapshot = server.root / f"{label}-snapshot.sqlite3"
    shutil.copy2(original, snapshot)
    # Preserve a residual WAL if shutdown did not checkpoint it.
    for suffix in ("-wal", "-shm"):
        path = Path(str(original) + suffix)
        if path.exists():
            shutil.copy2(path, Path(str(snapshot) + suffix))
    connection = sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    tables = []
    for row in connection.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='table' ORDER BY name"):
        name, sql = row
        columns = [dict(col) for col in connection.execute(
            f"PRAGMA table_info({quoted(name)})")]
        count = connection.execute(f"SELECT COUNT(*) FROM {quoted(name)}").fetchone()[0]
        scoped = {}
        if sid is not None:
            for col in columns:
                if col["name"] in ("session_id", "sessionID", "aggregate_id") or (name == "session_v2" and col["name"] == "id"):
                    scoped[col["name"]] = connection.execute(
                        f"SELECT COUNT(*) FROM {quoted(name)} WHERE {quoted(col['name'])}=?",
                        (sid,)).fetchone()[0]
        tables.append({"name": name, "sql": sql, "columns": columns,
                       "rows": count, "session_rows": scoped})
    for table in tables:
        emit("database_table", label=label, session_id=sid, **table)
    for table in ("event_sequence", "event"):
        emit("database_samples", label=label, table=table,
             rows=[dict(row) for row in connection.execute(f"SELECT * FROM {table} LIMIT 8")])
    emit("database_integrity", label=label,
         integrity=connection.execute("PRAGMA integrity_check").fetchone()[0])
    connection.close()
    return snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--mode", choices=["discover", "copy", "scale", "diagnose", "append"], required=True)
    parser.add_argument("--counts", type=int, nargs="+", default=[123000, 180000, 240000])
    parser.add_argument("--no-bisect", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    checkout = Path(__file__).resolve().parents[2]
    if root == checkout or checkout in root.parents:
        parser.error("--root must be outside the checkout, under the job TMPDIR")
    root.mkdir(parents=True, exist_ok=True)
    emit("environment", mode=args.mode, version=subprocess.check_output(
        [str(args.binary), "--version"], text=True).strip(),
        python=sys.version, memory=memory_evidence())
    if args.mode == "scale":
        scale(args.binary, root, args.counts, not args.no_bisect)
        return
    if args.mode == "append":
        append_routes(args.binary, root)
        return
    if args.mode == "diagnose":
        diagnose(args.binary, root)
        return
    if args.mode == "copy":
        copy_session(args.binary, root)
        return
    server = Server(args.binary, root / "server-a")
    try:
        server.start()
        tiny_template(server)
        routes(server)
        for path in ("/api/openapi", "/api/schema", "/api/swagger.json", "/openapi.json", "/api/route", "/api/routes", "/api/session", "/api/experimental/session/import"):
            record, value = server.request("GET", path)
            if isinstance(value, dict) and "paths" in value:
                emit("openapi_summary", **record, paths=list(value["paths"]))
            else:
                emit("discovery", **record, response=str(value)[:3000])
            if isinstance(value, dict):
                (root / (path.replace('/', '_') + '.json')).write_text(json.dumps(value, indent=2))
    finally:
        server.stop()
        inspect_database(server, "discovery")
        emit("memory_end", **memory_evidence())


if __name__ == "__main__":
    main()
