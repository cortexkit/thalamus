#!/usr/bin/env python3
"""Measure session replacement, leases, archive behavior, and row-log costs in a private DB."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time
from typing import Any

from host import Events, HERE, Host, scratch_processes
from rows import benchmark, connect, replace

SCHEMA_TABLES = ("session", "message", "part", "todo", "session_run_lease", "migration", "event", "event_sequence")


def private_db(runtime, db):
    runtime, db = Path(runtime).resolve(), Path(db).resolve()
    if HERE / "scratch" not in runtime.parents or runtime not in db.parents or not db.is_file():
        raise ValueError("replacement requires an existing DB under this probe's scratch/run-*")
    return db


def wait_for(predicate, description, timeout=30):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = predicate()
        if result:
            return result
        time.sleep(0.05)
    raise TimeoutError(description)


def leases(host, sid):
    with connect(host.db, readonly=True) as conn:
        return [dict(row) for row in conn.execute("SELECT * FROM session_run_lease WHERE session_id=?", (sid,))]


def newest_assistant(host, sid):
    with connect(host.db, readonly=True) as conn:
        rows = conn.execute("SELECT id,data FROM message WHERE session_id=? ORDER BY time_created DESC,id DESC", (sid,))
        for row in rows:
            data = json.loads(row["data"])
            if data.get("role") == "assistant":
                return {"id": row["id"], **data}


def open_turn(message):
    return bool(message and not message.get("time", {}).get("completed") and not message.get("error"))


def schema(host):
    with connect(host.db, readonly=True) as conn:
        result = {}
        for table in SCHEMA_TABLES:
            result[table] = {"columns": [dict(row) for row in conn.execute('PRAGMA table_info("%s")' % table)],
                             "indexes": [dict(row) for row in conn.execute('PRAGMA index_list("%s")' % table)],
                             "ddl": [dict(row) for row in conn.execute(
                                 "SELECT type,name,sql FROM sqlite_master WHERE tbl_name=? ORDER BY type,name", (table,))]}
        result["migrations"] = [dict(row) for row in conn.execute("SELECT * FROM migration ORDER BY id")]
        return result


def prompt(host, sid, text, asynchronous=False):
    return host.ok("POST", "/session/%s/%s" % (sid, "prompt_async" if asynchronous else "message"),
                   {"model": {"providerID": "probe", "modelID": "probe"}, "parts": [{"type": "text", "text": text}]},
                   timeout=120)


def idle(host, sid):
    return wait_for(lambda: sid not in host.ok("GET", "/session/status") and not any(
        row["active"] for row in leases(host, sid)), "turn becomes idle")


def timed_request(host, method, path, body):
    start = time.perf_counter()
    code, value = host.request(method, path, body, timeout=30)
    return {"status": code, "seconds": round(time.perf_counter() - start, 6), "body": value}


def run(args):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode-agent-data")
    scratch = HERE / "scratch"
    host = Host(args.binary, scratch)
    report: dict[str, Any] = {"runtime": str(host.root), "sqlite_python": sqlite3.sqlite_version,
              "binary": str(Path(args.binary).resolve()),
              "binary_sha256": hashlib.sha256(host.binary.read_bytes()).hexdigest()}
    events = None
    output = Path(args.output).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    try:
        report["version"] = subprocess.check_output([str(host.binary), "--version"], env=host.env, text=True).strip()
        report["startup_seconds"] = host.start()
        report["server_argv"] = host.argv
        original = host.ok("POST", "/session", {"title": "Original probe"})
        sid = original["id"]
        report["session_id"] = sid
        stream = Events(host)
        events = stream
        wait_for(lambda: len(stream.rows), "SSE connection event")
        prompt(host, sid, "OLD_HISTORY")
        idle(host, sid)
        report["schema"] = schema(host)
        # Warm both read APIs before replacing their backing rows.
        host.ok("GET", "/session/" + sid)
        host.ok("GET", "/session/%s/message" % sid)
        event_start = len(stream.rows)
        with connect(host.db, readonly=True) as conn:
            event_count = conn.execute("SELECT COUNT(*) FROM event").fetchone()[0]
        command = [sys.executable, str(HERE / "probe.py"), "replace", "--runtime", str(host.root),
                   "--db", str(host.db), "--session", sid]
        report["replacement"] = {"command": command,
            "result": json.loads(subprocess.check_output(command, text=True))}
        info = host.ok("GET", "/session/" + sid)
        messages = host.ok("GET", "/session/%s/message" % sid)
        todos = host.ok("GET", "/session/%s/todo" % sid)
        time.sleep(0.25)
        with connect(host.db, readonly=True) as conn:
            event_after = conn.execute("SELECT COUNT(*) FROM event").fetchone()[0]
        report["reads_after_replace"] = {"title": info["title"], "messages": messages, "todos": todos,
                                         "event_table_delta": event_after - event_count,
                                         "sse_window_seconds": 0.25, "sse_events": stream.rows[event_start:]}
        report["sse_initial_events"] = stream.rows[:event_start]
        before = len(host.model.requests)
        prompt(host, sid, "AFTER_REPLACE")
        idle(host, sid)
        provider = host.model.requests[before:]
        report["replacement_provider_requests"] = provider
        # Compare independent literal expectations with what actually reached the provider.
        chat = [row["body"]["messages"] for row in provider if row["body"].get("messages")]
        conversation = [[message for message in messages if message["role"] != "system"] for messages in chat]
        assert conversation == [[{"role": "user", "content": "REPLACED_HISTORY"},
                                 {"role": "assistant", "content": "REPLACED_ANSWER"},
                                 {"role": "user", "content": "AFTER_REPLACE"}]], conversation
        flattened = json.dumps(chat)
        assert "REPLACED_HISTORY" in flattened and "REPLACED_ANSWER" in flattened, flattened
        assert "OLD_HISTORY" not in flattened, flattened
        assert info["title"] == "REPLACED_SESSION"
        assert todos[0]["content"] == "REPLACED_TODO"

        archive_time = int(time.time() * 1000)
        archived = host.ok("PATCH", "/session/" + sid, {"time": {"archived": archive_time}})
        archive_events = wait_for(lambda: [row for row in stream.rows if row.get("type") == "session.updated"
            and row.get("properties", {}).get("info", {}).get("time", {}).get("archived") == archive_time],
            "SSE archive update control")
        report["archive"] = {"patch": archived,
            "default_list_contains": any(row["id"] == sid for row in host.ok("GET", "/session")),
            "sse_archive_control_events": archive_events,
            "global_list_status_and_body": host.request("GET", "/experimental/session")}
        prompt(host, sid, "PROMPT_WHILE_ARCHIVED")
        idle(host, sid)
        report["archive"]["prompt_completed"] = not open_turn(newest_assistant(host, sid))
        report["archive"]["after_prompt_list_contains"] = any(row["id"] == sid for row in host.ok("GET", "/session"))
        report["archive"]["patch_null"] = host.request("PATCH", "/session/" + sid, {"time": {"archived": None}})
        with connect(host.db) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("UPDATE session SET time_archived=NULL WHERE id=?", (sid,))
        report["archive"]["sql_clear_list_contains"] = any(row["id"] == sid for row in host.ok("GET", "/session"))
        report["archive"]["sql_clear_global_list_contains"] = any(
            row["id"] == sid for row in host.ok("GET", "/experimental/session"))

        with ThreadPoolExecutor(max_workers=1) as pool:
            for duration, name in ((0.35, "short"), (11, "over_timeout")):
                with connect(host.db) as lock:
                    lock.execute("BEGIN IMMEDIATE")
                    future = pool.submit(timed_request, host, "PATCH", "/session/" + sid,
                                         {"title": "LOCK_" + name})
                    time.sleep(duration)
                    lock.rollback()
                report["lock_" + name] = future.result()
            with connect(host.db) as lock:
                lock.execute("BEGIN IMMEDIATE")
                start = time.perf_counter()
                try:
                    with connect(host.db, timeout=0.1) as contender:
                        contender.execute("BEGIN IMMEDIATE")
                        contender.execute("UPDATE session SET title='SHOULD_NOT_COMMIT' WHERE id=?", (sid,))
                except sqlite3.OperationalError as error:
                    report["competing_writer"] = {"error": str(error), "seconds": round(time.perf_counter() - start, 6)}
                lock.rollback()
            report["competing_writer"]["title_after"] = host.ok("GET", "/session/" + sid)["title"]

        report["busy_before"] = host.ok("GET", "/session/status")
        host.model.release.clear()
        host.model.arrived.clear()
        host.model.hold_next = True
        prompt(host, sid, "HOLD_TURN", asynchronous=True)
        assert host.model.arrived.wait(15), "fake provider never received the held turn"
        report["busy_during"] = host.ok("GET", "/session/status")
        report["lease_during"] = leases(host, sid)
        report["assistant_during"] = newest_assistant(host, sid)
        host.model.release.set()
        idle(host, sid)
        report["busy_after"] = host.ok("GET", "/session/status")
        report["lease_after"] = leases(host, sid)

        host.model.release.clear()
        host.model.arrived.clear()
        host.model.hold_next = True
        prompt(host, sid, "CRASH_TURN", asynchronous=True)
        assert host.model.arrived.wait(15), "crash turn did not reach provider"
        report["lease_before_crash"] = leases(host, sid)
        process = host.process
        assert process is not None
        host.guard.signal_member(process, signal.SIGKILL)
        process.wait(timeout=10)
        host.stop()
        events.close()
        events = None
        report["lease_after_crash"] = leases(host, sid)
        host.model.release.set()
        report["restart_seconds"] = host.start()
        report["busy_after_restart"] = host.ok("GET", "/session/status")
        report["lease_after_restart"] = leases(host, sid)
        report["assistant_after_restart"] = newest_assistant(host, sid)
        report["open_turn_after_restart"] = open_turn(report["assistant_after_restart"])
        reclaim_started = time.perf_counter()
        prompt(host, sid, "RESUME_AFTER_CRASH")
        report["reclaim_seconds"] = round(time.perf_counter() - reclaim_started, 6)
        idle(host, sid)
        report["lease_after_reclaim"] = leases(host, sid)
        report["assistant_after_reclaim"] = newest_assistant(host, sid)

        size_session = host.ok("POST", "/session", {"title": "Synthetic large session"})["id"]
        prompt(host, size_session, "SIZE_TEMPLATE")
        idle(host, size_session)
        report["size"] = benchmark(host.db, size_session, host.root, args.parts)
        report["checks"] = {"replaced_history_visible": True,
                            "archive_prompt_completed": report["archive"]["prompt_completed"],
                            "busy_during": sid in report["busy_during"],
                            "busy_after": sid not in report["busy_after"],
                            "open_crash_turn": report["open_turn_after_restart"],
                            "sql_unarchive_visible": report["archive"]["sql_clear_list_contains"]}
        assert all(report["checks"].values()), report["checks"]
    except BaseException as error:
        report["error"] = repr(error)
        raise
    finally:
        try:
            host.close()
            if events:
                events.close()
            report["cleanup"] = {"ledger": json.loads(host.guard.ledger_path.read_text()),
                                 "scratch_command_lines": scratch_processes(scratch)}
            assert not report["cleanup"]["ledger"] and not report["cleanup"]["scratch_command_lines"], report["cleanup"]
        finally:
            output.write_text(json.dumps(report, indent=2) + "\n")
            print(json.dumps({"output": str(output), "runtime": str(host.root), "checks": report.get("checks"),
                              "error": report.get("error"), "cleanup": report.get("cleanup")}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    measure = commands.add_parser("run")
    measure.add_argument("--binary", required=True, type=Path)
    measure.add_argument("--parts", type=int, default=50000)
    measure.add_argument("--output", required=True)
    writer = commands.add_parser("replace")
    writer.add_argument("--runtime", required=True, type=Path)
    writer.add_argument("--db", required=True, type=Path)
    writer.add_argument("--session", required=True)
    commands.add_parser("audit")
    args = parser.parse_args()
    if args.command == "replace":
        try:
            db = private_db(args.runtime, args.db)
        except ValueError as error:
            parser.error(str(error))
        print(json.dumps(replace(db, args.session)))
    elif args.command == "audit":
        rows = scratch_processes(HERE / "scratch")
        print(json.dumps({"scratch_command_lines": rows, "count": len(rows)}))
        if rows:
            raise SystemExit(1)
    else:
        run(args)


if __name__ == "__main__":
    main()
