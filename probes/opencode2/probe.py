#!/usr/bin/env python3
"""Measure a private OpenCode 2 server for the harness module, with a scripted model.

  python3 probes/opencode2/probe.py --binary <opencode2> process [--quiet 65]
  python3 probes/opencode2/probe.py --binary <opencode2> plugins
  python3 probes/opencode2/probe.py --binary <opencode2> scenarios [--replace-read | --disable-builtins]
  python3 probes/opencode2/probe.py --binary <opencode2> compaction
  python3 probes/opencode2/probe.py --binary <opencode2> tree

`process` covers launch flags, password handling, version/readiness, the process tree
and stop. `plugins` loads the 1.x plugin shapes (a file path, a v1 function export and
the shipped 1.x bridge directory) and the 2.x layouts to see what OpenCode 2 does with
them. `scenarios` loads the `{id, setup}` probe plugin and drives turns, steer/queue,
repeated IDs, synthetic notices, interrupt, failure, hook refusals, tools and manual
compaction. `compaction` fills a small window with automatic compaction on and off.
`tree` reads the process tree while a shell tool runs and what TERM or KILL leaves.

Each run uses its own scratch root, deleted at the end, and checks that the listener
on port 9999, the operator's own OpenCode server, is unchanged, so a run can show it
never replaced or stopped that server. No real model provider is ever called.
"""
import argparse
import json
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "opencode"))
from process_guard import (ProcessGroupManager, command_points_into_runtime, process_identity)  # type: ignore[reportMissingImports]
from host import Events, Host, Model, emit, listener_9999

TERMINAL = ("session.execution.succeeded", "session.execution.failed", "session.execution.interrupted")


def kinds(rows):
    return [r["data"].get("type") for r in rows if isinstance(r["data"], dict)]


def run_process(binary, quiet):
    # 1. Password from OPENCODE_PASSWORD: auth matrix over native and 1.x paths.
    host = Host(binary)
    try:
        info = host.start()
        emit("VERSION_INFO", host.ready_seconds, info)
        emit("ARGV", host.argv[1:])
        emit("LOG_HEAD", [l for l in host.log_path.read_text().splitlines() if "listening" in l or "password" in l])
        for path in ("/api/info", "/api/session", "/openapi.json", "/api/health", "/global/health", "/session",
                     "/event", "/doc"):
            emit("AUTH", path,
                 {"none": host.request("GET", path, password="")[:2],
                  "wrong_password": host.request("GET", path, password="wrong")[:2],
                  "wrong_username": host.request("GET", path, username="someone")[:2],
                  "correct": host.request("GET", path)[:2]})
        emit("TREE", host.tree())
        if quiet:
            began = time.monotonic()
            time.sleep(quiet)
            emit("QUIET", round(time.monotonic() - began, 3), "alive", host.process.poll() is None,
                 host.request("GET", "/api/info")[:2])
        status, _, spec = host.request("GET", "/openapi.json")
        if status == 200:
            emit("OPENAPI_PATHS", len(spec["paths"]), sorted(spec["paths"]))
        emit("STOP", host.stop())
    finally:
        host.stop()
        emit("SCRATCH_REMOVED", host.cleanup())
    # 2. Legacy OPENCODE_SERVER_PASSWORD name.
    host = Host(binary, password_env="OPENCODE_SERVER_PASSWORD")
    try:
        host.start()
        emit("LEGACY_PASSWORD_ENV", host.request("GET", "/api/info")[:2], host.request("GET", "/api/info", password="")[:2])
    finally:
        emit("LEGACY_STOP", host.stop())
        host.cleanup()
    # 3. No password variable: the server invents one and prints it to stdout.
    host = Host(binary, no_password_env=True)
    try:
        status = None
        host.base = None
        (host.root / "opencode.json").write_text(json.dumps(host.config()))
        try:
            host.start()
        except RuntimeError as error:
            status = str(error)[:200]
        printed = [l for l in host.log_path.read_text().splitlines() if l.startswith("server password ")]
        emit("NO_PASSWORD_ENV", {"ready_without_credentials": status is None, "printed_password_lines": len(printed)})
        if printed:
            host.password = printed[0].split(" ", 2)[2]
            emit("NO_PASSWORD_ENV_PRINTED_WORKS", host.request("GET", "/api/info")[:2])
    finally:
        emit("NO_PASSWORD_STOP", host.stop())
        host.cleanup()


def run_plugins(binary):
    cases = [
        ("FILE_PATH_V2", HERE / "plugin.mjs", "file"),
        ("V1_FUNCTION_EXPORT", HERE.parent / "opencode" / "plugin.mjs", "package"),
        ("V1_BRIDGE_DIRECTORY", HERE.parents[1] / "opencode-plugin" / "thalamus", None),
        ("V2_INDEX_ONLY", HERE / "plugin.mjs", "index-only"),
        ("DUAL_ENTRY_DIRECTORY", HERE / "plugin.mjs", "dual"),
    ]
    for label, plugin, layout in cases:
        host = Host(binary, plugin=str(plugin), plugin_layout=layout or "package")
        try:
            host.start()
            status, _, session = host.request("POST", "/api/session", {"title": "Probe"})
            sid = session["data"]["id"]
            events = Events(host)
            host.request("POST", "/api/session/%s/prompt" % sid, {"text": "PLAIN_TURN HISTORY_BYTES"})
            done = events.wait(lambda d: d.get("type") in TERMINAL and sid in json.dumps(d), timeout=15)
            log = host.log_path.read_text().splitlines()
            emit(label, {
                "plugin_list": host.request("GET", "/api/plugin")[2],
                "plugin_log_kinds": sorted({e["kind"] for e in host.plugin_entries()}),
                "model_requests": len(Model.requests),
                "wire_has_history_bytes": "HISTORY_BYTES" in json.dumps([r["body"] for r in Model.requests]),
                "turn_end": done and done["data"]["type"],
                "server_log_plugin_lines": [l[:400] for l in log if "plugin" in l.lower() and "watcher" not in l][:6],
            })
        finally:
            host.stop()
            host.cleanup()
            Model.requests.clear()


def run_scenarios(binary, replace_read, disable_builtins=False):
    extra = {"compaction": {"auto": False}}
    if disable_builtins:
        # A leading '-' in `plugins` removes a host plugin. AFT (the tool provider that
        # replaces these built-ins) writes exactly these entries in its setup, so this
        # measures the configuration the module would write for it.
        extra["plugins"] = ["-opencode.tool.shell", "-opencode.tool.patch"]
    host = Host(binary, plugin=str(HERE / "plugin.mjs"), extra_config=extra)
    if replace_read:
        host_env = host.env

        def env():
            value = host_env()
            value["PROBE_REPLACE_READ"] = "1"
            return value
        host.env = env
    try:
        host.start()
        events = Events(host)
        emit("READY", host.ready_seconds)

        def new():
            status, _, value = host.request("POST", "/api/session", {"title": "Probe"})
            assert status == 200, value
            return value["data"]["id"]

        def prompt(sid, text, mid=None, delivery=None, resume=None):
            body = {"text": text}
            if mid:
                body["id"] = mid
            if delivery:
                body["delivery"] = delivery
            if resume is not None:
                body["resume"] = resume
            return host.request("POST", "/api/session/%s/prompt" % sid, body)

        def synthetic(sid, text, mid=None, delivery=None, resume=None):
            body = {"text": text}
            if mid:
                body["id"] = mid
            if delivery:
                body["delivery"] = delivery
            if resume is not None:
                body["resume"] = resume
            return host.request("POST", "/api/session/%s/synthetic" % sid, body)

        def terminal(sid, start, timeout=20):
            row = events.wait(lambda d: d.get("type") in TERMINAL and sid in json.dumps(d), timeout, start)
            return row

        def history(sid):
            status, _, value = host.request("GET", "/api/session/%s/message?limit=200" % sid)
            rows = value["data"] if status == 200 else []
            return list(reversed(rows))

        def wire(start):
            out = []
            for r in Model.requests[start:]:
                out.append([{"role": m.get("role"), "content": m.get("content"),
                             "tools": [c["function"]["name"] for c in m.get("tool_calls") or []]}
                            for m in r["body"].get("messages", []) if m.get("role") != "system"])
            return out

        def brief(rows):
            out = []
            for row in rows:
                item = {"id": row.get("id"), "type": row.get("type")}
                for key in ("text", "outcome", "finish", "description"):
                    if key in row:
                        item[key] = row[key]
                if row.get("type") == "assistant":
                    item["content"] = [c.get("type") + ":" + str(c.get("text") or c.get("name")) for c in row.get("content", [])]
                out.append(item)
            return out

        def session_events(sid, start):
            rows = []
            t0 = None
            for r in events.of(sid, start):
                t0 = t0 or r["time"]
                kind = r["data"].get("type")
                data = r["data"].get("data", {})
                rows.append([round((r["time"] - t0) * 1000, 2), kind,
                             {k: data[k] for k in ("outcome", "reason", "messageID", "inputID", "delivery", "id", "error")
                              if k in data}])
            return rows

        # A. Normal tool turn; the context hook rewrites HISTORY_BYTES in place.
        sid = new()
        start, count = len(events.rows), len(Model.requests)
        emit("A_PROMPT", prompt(sid, "HISTORY_BYTES TOOL_TURN", "msg_probe_normal"))
        end = terminal(sid, start)
        time.sleep(0.2)
        emit("A_TERMINAL", end and end["data"]["type"])
        emit("A_EVENTS", session_events(sid, start))
        emit("A_WIRE", wire(count))
        emit("A_WIRE_TOOLS", [t["function"]["name"] for t in Model.requests[count]["body"].get("tools", [])])
        emit("A_WIRE_TOOL_DESCRIPTIONS", {t["function"]["name"]: t["function"]["description"][:60]
                                          for t in Model.requests[count]["body"].get("tools", [])})
        emit("A_HISTORY", brief(history(sid)))
        emit("A_CONTEXT_ROUTE", brief(host.request("GET", "/api/session/%s/context" % sid)[2]["data"]))
        emit("A_ACTIVE_AFTER", host.request("GET", "/api/session/active"))
        # The durable per-session log: replay after an aggregate sequence, without following.
        for after in ("", "&after=-1", "&after=0", "&after=10"):
            status, kind, log = host.request("GET", "/api/experimental/session/%s/log?follow=false%s" % (sid, after))
            frames = [line for line in str(log).splitlines() if line.startswith("data:")] if status == 200 else []
            emit("A_LOG", after or "(none)", status, kind, len(frames),
                 [json.loads(f[5:]).get("type") for f in frames[:3]], frames[-1][:160] if frames else str(log)[:200])
        sse_seqs = [(r["data"].get("type"), r["data"].get("durable", {}).get("seq")) for r in events.of(sid, start)]
        emit("A_SSE_DURABLE_SEQ", sse_seqs)

        # B. Repeated prompt ID after the turn ended: same text, then different text.
        count, start = len(Model.requests), len(events.rows)
        emit("B_SAME_ID_SAME_TEXT", prompt(sid, "HISTORY_BYTES TOOL_TURN", "msg_probe_normal"))
        time.sleep(1.5)
        emit("B_EXTRA_MODEL_CALLS", len(Model.requests) - count, kinds(events.of(sid, start)))
        emit("B_SAME_ID_OTHER_TEXT", prompt(sid, "CHANGED_TEXT", "msg_probe_normal"))
        emit("B_HISTORY_COUNT_OF_ID", sum(1 for r in history(sid) if r.get("id") == "msg_probe_normal"))

        # C. Replacing the messages array (assignment, not in-place).
        sid = new()
        count, start = len(Model.requests), len(events.rows)
        prompt(sid, "HISTORY_BYTES REPLACE_ARRAY")
        terminal(sid, start)
        emit("C_REPLACE_WIRE", wire(count))
        emit("C_REPLACE_HISTORY", brief(history(sid)))

        # D. Throwing in the context hook: does the host still call the model?
        sid = new()
        count, start = len(Model.requests), len(events.rows)
        emit("D_DENY_PROMPT", prompt(sid, "CONTEXT_DENY"))
        end = terminal(sid, start, timeout=15)
        time.sleep(0.3)
        emit("D_DENY_MODEL_CALLS", len(Model.requests) - count)
        emit("D_DENY_TERMINAL", end and end["data"])
        emit("D_DENY_EVENTS", session_events(sid, start))
        emit("D_DENY_HISTORY", brief(history(sid)))

        # E. Throwing in tool execute.before.
        sid = new()
        count, start = len(Model.requests), len(events.rows)
        prompt(sid, "GATE_DENY TOOL_TURN")
        end = terminal(sid, start)
        time.sleep(0.2)
        emit("E_GATE_TERMINAL", end and end["data"]["type"])
        emit("E_GATE_WIRE", wire(count))
        emit("E_GATE_HISTORY", brief(history(sid)))

        # F. Plugin tool registered with code mode off.
        sid = new()
        count, start = len(Model.requests), len(events.rows)
        prompt(sid, "ECHO_TURN TOOL_TURN")
        end = terminal(sid, start)
        time.sleep(0.2)
        emit("F_ECHO_TERMINAL", end and end["data"]["type"])
        emit("F_ECHO_WIRE", wire(count))

        # G. Dropping a built-in from the request through the context hook.
        sid = new()
        count, start = len(Model.requests), len(events.rows)
        prompt(sid, "DROP_SHELL")
        terminal(sid, start)
        emit("G_DROP_WIRE_TOOLS", [t["function"]["name"] for t in Model.requests[count]["body"].get("tools", [])])

        # H. Busy steer and queue while the model call is held, plus a busy duplicate ID.
        sid = new()
        Model.arrived.clear()
        Model.release.clear()
        count, start = len(Model.requests), len(events.rows)
        emit("H_FIRST", prompt(sid, "HOLD TOOL_TURN", "msg_probe_busy"))
        assert Model.arrived.wait(10)
        emit("H_ACTIVE_WHILE_BUSY", host.request("GET", "/api/session/active"))
        emit("H_STEER", prompt(sid, "STEER_BYTES", "msg_probe_steer", delivery="steer"))
        emit("H_QUEUE", prompt(sid, "QUEUE_BYTES", "msg_probe_queue", delivery="queue"))
        emit("H_STEER_REPEAT", prompt(sid, "STEER_BYTES", "msg_probe_steer", delivery="steer"))
        emit("H_STEER_REPEAT_CHANGED", prompt(sid, "STEER_CHANGED_BYTES", "msg_probe_steer", delivery="steer"))
        emit("H_SYNTHETIC_STEER", synthetic(sid, "BUSY_NOTICE_BYTES", "msg_probe_busy_notice", delivery="steer"))
        emit("H_INVALID_DELIVERY", prompt(sid, "INVALID_BYTES", delivery="invalid"))
        emit("H_INBOX_WHILE_HELD", host.request("GET", "/api/session/%s/inbox" % sid))
        Model.release.set()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if "QUEUE_BYTES" in json.dumps(wire(count)) and terminal(sid, start, timeout=0.05):
                ends = [r for r in events.of(sid, start) if r["data"].get("type") in TERMINAL]
                if len(ends) >= 2 or "PROBE_DONE" in json.dumps(history(sid)[-1:]):
                    break
            time.sleep(0.05)
        time.sleep(1.0)
        emit("H_WIRE", wire(count))
        emit("H_EVENTS", session_events(sid, start))
        emit("H_HISTORY", brief(history(sid)))
        emit("H_STEER_ID_ROWS", sum(1 for r in history(sid) if r.get("id") == "msg_probe_steer"))

        # I. Synthetic notices: idle without resume, read-back, repeat, then resume.
        sid = new()
        count, start = len(Model.requests), len(events.rows)
        notice = "NOTICE_BYTES\nUnicode: café 🧭\n"
        emit("I_SYNTHETIC_IDLE_NO_RESUME", synthetic(sid, notice, "msg_probe_notice", resume=False))
        time.sleep(1.0)
        emit("I_MODEL_CALLS_AFTER_NO_RESUME", len(Model.requests) - count, kinds(events.of(sid, start)))
        emit("I_GET_NOTICE", host.request("GET", "/api/session/%s/message/msg_probe_notice" % sid))
        emit("I_SYNTHETIC_REPEAT", synthetic(sid, notice, "msg_probe_notice", resume=False))
        emit("I_SYNTHETIC_REPEAT_CHANGED", synthetic(sid, "OTHER", "msg_probe_notice", resume=False))
        emit("I_NOTICE_ROWS", sum(1 for r in history(sid) if r.get("id") == "msg_probe_notice"))
        start2 = len(events.rows)
        emit("I_SYNTHETIC_RESUME", synthetic(sid, "WAKE_NOTICE", "msg_probe_wake"))
        end = terminal(sid, start2)
        time.sleep(0.2)
        emit("I_WAKE_TERMINAL", end and end["data"]["type"])
        emit("I_WIRE", wire(count))
        emit("I_HISTORY", brief(history(sid)))
        emit("I_EVENTS", session_events(sid, start))

        # J. Interrupt while the model call is held.
        sid = new()
        Model.arrived.clear()
        Model.release.clear()
        start = len(events.rows)
        prompt(sid, "HOLD INTERRUPT_TURN")
        assert Model.arrived.wait(10)
        began = time.monotonic()
        emit("J_INTERRUPT", host.request("POST", "/api/session/%s/interrupt" % sid))
        returned = time.monotonic()
        end = terminal(sid, start, timeout=10)
        emit("J_INTERRUPT_MS", {"http": round((returned - began) * 1000, 2),
                                "terminal": end and round((end["time"] - began) * 1000, 2)})
        Model.release.set()
        time.sleep(0.5)
        emit("J_EVENTS", session_events(sid, start))
        emit("J_HISTORY", brief(history(sid)))
        emit("J_INTERRUPT_IDLE_AGAIN", host.request("POST", "/api/session/%s/interrupt" % sid))

        # K. Non-retryable provider failure.
        sid = new()
        start = len(events.rows)
        prompt(sid, "FAIL_TURN")
        end = terminal(sid, start)
        time.sleep(0.3)
        emit("K_FAIL_TERMINAL", end and end["data"])
        emit("K_EVENTS", session_events(sid, start))
        emit("K_HISTORY", brief(history(sid)))

        # L. wait endpoint while busy, and manual compaction with a plugin-supplied summary.
        sid = new()
        Model.arrived.clear()
        Model.release.clear()
        start = len(events.rows)
        prompt(sid, "HOLD WAIT_TURN")
        assert Model.arrived.wait(10)
        threading_release(Model, 0.5)
        began = time.monotonic()
        emit("L_WAIT", host.request("POST", "/api/experimental/session/%s/wait" % sid, timeout=20),
             round((time.monotonic() - began) * 1000, 1))
        count, start = len(Model.requests), len(events.rows)
        emit("L_COMPACT", host.request("POST", "/api/session/%s/compact" % sid, {}))
        terminal(sid, start, timeout=10)
        time.sleep(0.5)
        emit("L_COMPACT_MODEL_CALLS", len(Model.requests) - count, kinds(events.of(sid, start)))
        emit("L_COMPACT_HISTORY", brief(history(sid)))

        # M. 1.x routes against this server.
        emit("M_V1_ROUTES", {path: host.request(method, path, body)[:2] for method, path, body in (
            ("GET", "/session", None), ("GET", "/session/status", None), ("GET", "/global/health", None),
            ("POST", "/session/%s/prompt_async" % sid, {"parts": [{"type": "text", "text": "x"}]}),
            ("POST", "/session/%s/abort" % sid, {}))})

        entries = host.plugin_entries()
        emit("HOOK_COUNTS", {k: sum(e["kind"] == k for e in entries) for k in sorted({e["kind"] for e in entries})})
        emit("TOOL_TRANSFORM", [e["value"] for e in entries if e["kind"].startswith("tool.transform")])
        emit("COMPACTION_HOOK", [e["value"] for e in entries if e["kind"] == "session.compaction"])
        emit("PROMPT_HOOK", [e["value"] for e in entries if e["kind"] == "session.prompt"][:12])
        emit("STOP", host.stop())
    finally:
        host.stop()
        if host.log_path.exists():
            emit("SERVER_LOG_WARNINGS", [l[:500] for l in host.log_path.read_text().splitlines()
                                         if "level=WARN" in l or "level=ERROR" in l][:40])
        emit("SCRATCH_REMOVED", host.cleanup())


def run_compaction(binary):
    """Report a nearly full window and see whether the host compacts on its own.

    The model reports prompt_tokens close to a small context limit, so automatic
    compaction becomes due. The same turns run with `compaction.auto` true and false.
    """
    for auto in (True, False):
        host = Host(binary, plugin=str(HERE / "plugin.mjs"), context_limit=4096,
                    extra_config={"compaction": {"auto": auto}})
        Model.prompt_tokens = 4000
        try:
            host.start()
            events = Events(host)
            status, _, value = host.request("POST", "/api/session", {"title": "Probe"})
            sid = value["data"]["id"]
            count = len(Model.requests)
            for index in range(3):
                start = len(events.rows)
                host.request("POST", "/api/session/%s/prompt" % sid, {"text": "FILL_TURN %d" % index})
                events.wait(lambda d: d.get("type") in TERMINAL and sid in json.dumps(d), 20, start)
                time.sleep(0.3)
            found = [k for k in kinds(events.of(sid)) if "compaction" in k]
            hook = [e for e in host.plugin_entries() if e["kind"] == "session.compaction"]
            emit("COMPACTION_AUTO_%s" % str(auto).upper(), {
                "model_requests": len(Model.requests) - count, "compaction_events": found,
                "compaction_hook_calls": len(hook),
                "history_types": [r.get("type") for r in reversed(
                    host.request("GET", "/api/session/%s/message?limit=100" % sid)[2]["data"])]})
        finally:
            host.stop()
            host.cleanup()
            Model.prompt_tokens = 10


def sleepers(host):
    import subprocess

    output = subprocess.run(["ps", "-axo", "pid="], capture_output=True, text=True).stdout
    sleep_path = host.root / "sleep"
    processes = []
    for value in output.splitlines():
        try:
            identity = process_identity(int(value.strip()))
        except ValueError:
            continue
        if identity and command_points_into_runtime(identity, sleep_path):
            processes.append({"pid": identity["pid"], "pgid": identity["pgid"],
                              "start_time": identity["start_time"], "runtime_dir": str(host.root),
                              "command": identity["command"][:160]})
    return processes


def run_tree(binary):
    """Process tree while a built-in shell tool runs, and what TERM or KILL of the server group leaves."""
    import shutil
    import signal

    for how in ("TERM", "KILL"):
        host = Host(binary, plugin=str(HERE / "plugin.mjs"))
        try:
            sleep_binary = shutil.which("sleep")
            if not sleep_binary:
                raise RuntimeError("sleep is required for the private process-tree probe")
            # Give the sleeper a private argv[0] so cleanup can distinguish it from unrelated sleeps.
            (host.root / "sleep").symlink_to(sleep_binary)
            setattr(host.model, "runtime_dir", host.root)
            host.start()
            assert host.process is not None
            Events(host)
            _, _, value = host.request("POST", "/api/session", {"title": "Probe"})
            sid = value["data"]["id"]
            host.request("POST", "/api/session/%s/prompt" % sid, {"text": "SLEEP_TOOL TOOL_TURN"})
            deadline = time.monotonic() + 15
            tool_processes = []
            while time.monotonic() < deadline:
                tool_processes = sleepers(host)
                if tool_processes:
                    for process in tool_processes:
                        host.guard.track_external(process["pid"], process["runtime_dir"])
                    break
                time.sleep(0.1)
            emit("TREE_DURING_TOOL_" + how, {"server_group": host.tree(), "tool_processes": tool_processes,
                                             "server_pid": host.process.pid})
            if how == "KILL" and host.process.poll() is None:
                host.guard.signal_member(host.process, signal.SIGKILL)
                host.process.wait()
            time.sleep(0.5)
            left = sleepers(host)
            for process in left:
                if process["pid"] not in host.guard.external_processes:
                    host.guard.track_external(process["pid"], process["runtime_dir"])
            emit("LEFT_AFTER_" + how, left)
            stopped = host.stop()
            emit("STOP_" + how, stopped or {"returncode": host.process.returncode})
            for pid in list(host.guard.external_processes):
                host.guard.stop_external(pid)
            emit("LEFT_CLEANUP_" + how, sleepers(host))
        finally:
            host.stop()
            host.cleanup()


def threading_release(model, delay):
    import threading
    threading.Timer(delay, model.release.set).start()


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode2-probe")
    reaper = ProcessGroupManager("opencode2-probe")
    reaper.cleanup()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True, help="private OpenCode 2 executable (never the operator's)")
    parser.add_argument("mode", choices=["process", "plugins", "scenarios", "compaction", "tree"])
    parser.add_argument("--quiet", type=int, default=0, help="seconds of idle observation in process mode")
    parser.add_argument("--replace-read", action="store_true", help="replace the built-in read tool by name")
    parser.add_argument("--disable-builtins", action="store_true",
                        help="remove the host's shell and patch tool plugins in config")
    args = parser.parse_args()
    before = listener_9999()
    emit("OPERATOR_BEFORE", before)
    try:
        {"process": lambda: run_process(args.binary, args.quiet),
         "plugins": lambda: run_plugins(args.binary),
         "compaction": lambda: run_compaction(args.binary),
         "tree": lambda: run_tree(args.binary),
         "scenarios": lambda: run_scenarios(args.binary, args.replace_read, args.disable_builtins)}[args.mode]()
    finally:
        after = listener_9999()
        emit("OPERATOR_AFTER", after)
        assert before == after, "operator listener changed"
        emit("OPERATOR_UNCHANGED", True)
