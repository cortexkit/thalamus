"""Record an OpenCode session in a source release, then import its raw rows."""

import base64
import io
import json
import secrets
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
from threading import Thread
from typing import cast
from urllib.parse import quote

from common import HTTPError, OC_LINUX, PNG, REPO, child, encoded, environment, http, tarball


MODEL = {"id": "probe", "providerID": "probe"}
PINNED = {"2.3.2", "2.4.1", "2.4.2", "2.4.3", "2.4.4", "2.4.5", "2.4.6"}
SUMMARY = """## Objective
- Record a synthetic chat for an import probe.

## Requirements
- Use a loopback model and a disposable project.

## Decisions
- Exercise the source host's native storage.

## Work State
### Completed
- Recorded text, a tool call, and a tiny image.

### Active
- Measuring summary persistence.

### Blocked
- (none)

## Next Move
1. Reopen the session with the next release.

## Relevant Files
- (none)

## Important Context
- All chat content is synthetic.
"""


def binary(version, cache):
    dest = cache / f"oc-{version}"
    dest.mkdir(exist_ok=True)
    path = dest / "opencode"
    if not path.exists():
        if version in PINNED:
            subprocess.run(["bash", str(REPO / "probes/opencode-linux/fetch.sh"), str(dest), version],
                           stdout=sys.stderr, check=True, timeout=120)
        else:
            tgz = dest / "package.tgz"
            print(f"OpenCode {version} archive SHA-256: {tarball(OC_LINUX, version, tgz)}", file=sys.stderr)
            with tarfile.open(tgz) as tf:
                stream = tf.extractfile("package/bin/opencode")
                if stream is None:
                    raise ValueError(f"OpenCode {version} archive lacks a readable binary")
                with stream:
                    path.write_bytes(stream.read())
            path.chmod(0o755)
            tgz.unlink()
    actual = subprocess.check_output([path, "--version"], env=environment(dest / "version-home"),
                                     cwd=dest / "version-home", timeout=15).decode().strip()
    if actual.removeprefix("opencode v") != version:
        raise RuntimeError(f"Expected OpenCode {version}, got {actual!r}")
    return path


def poll(check, seconds, description):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if result := check():
            return result
        time.sleep(0.06)
    raise TimeoutError(description)


@contextmanager
def server(executable, version, state, work, mock_url):
    env = environment(state / "home")
    for name in ("config", "state", "data", "cache"):
        env[f"XDG_{name.upper()}_HOME"] = str(state / name)
    config = state / "opencode.json"
    settings = {
        "model": "probe/probe", "enabled_providers": ["probe"], "permission": "allow",
        "provider": {"probe": {"npm": "@ai-sdk/openai-compatible", "name": "Loopback probe",
                                "options": {"baseURL": mock_url + "/v1", "apiKey": "fixture-key"},
                                "models": {"probe": {"name": "Probe", "reasoning": True,
                                                     "modalities": {"input": ["image", "text"], "output": ["text"]},
                                                     "limit": {"context": 32768, "output": 1024}}}}},
        "compaction": {"auto": False},
    }
    if version.startswith(("2.3.", "2.4.")):
        settings["experimental"] = {"part_rows": False}
    config.write_bytes(encoded(settings))
    password = secrets.token_hex(24)
    env.update(OPENCODE_CONFIG=str(config), OPENCODE_DISABLE_AUTOUPDATE="true",
               OPENCODE_DISABLE_DEFAULT_PLUGINS="true", OPENCODE_DISABLE_MODELS_FETCH="true",
               OPENCODE_DISABLE_PROJECT_CONFIG="true", OPENCODE_CONFIG_PROJECT_DISABLE="true",
               OPENCODE_DISABLE_CLAUDE_CODE_PROMPT="1", OPENCODE_DISABLE_EXTERNAL_SKILLS="true",
               OPENCODE_PASSWORD=password, SHELL="/bin/sh")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    basic = base64.b64encode(f"opencode:{password}".encode()).decode()

    def request(path, body=None):
        return http(url, path, body, headers={"Authorization": f"Basic {basic}"})

    log = state / f"server-{version}.log"
    with child([executable, "serve", "--hostname", "127.0.0.1", "--port", str(port), "--print-logs"],
               log, cwd=work, env=env, stdout=subprocess.DEVNULL) as proc:
        def healthy():
            if proc.poll() is not None:
                raise RuntimeError(f"OpenCode {version} server exited: {log.read_text()[-2500:]}")
            try:
                # The public health route answers before migrations and the session
                # service are ready. Probe the authenticated service instead.
                return http(url, "/api/session/active", timeout=1, headers={"Authorization": f"Basic {basic}"})
            except HTTPError as error:
                if error.status != 503:
                    raise
                return None
            except OSError:
                return None

        poll(healthy, 20, f"OpenCode {version} readiness: {log}")
        yield request


def api(request, path, body=None):
    reply = json.loads(request(path, body))
    return reply["data"] if isinstance(reply, dict) and "data" in reply else reply


def db_location(state):
    return state / "data/opencode/opencode.db"


def inspect_rows(state, sid):
    db = db_location(state)
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        schema = tuple(conn.execute("SELECT name, sql FROM sqlite_master WHERE type='table' ORDER BY name"))
        rows = list(conn.execute("SELECT id, type, data FROM session_message WHERE session_id=? ORDER BY seq", (sid,)))
        split = list(conn.execute("SELECT message_id, data FROM session_part WHERE session_id=? ORDER BY message_id, ordinal", (sid,))) if any(
            name == "session_part" for name, _ in schema) else []
        return schema, rows, split


def wire_record(mid, kind, data):
    # Match agent_streams::records::record: prepend relational columns and preserve the
    # native object's members (including tool-input key order) without re-encoding them.
    data = data.lstrip().removeprefix("{").lstrip()
    prefix = b'{"id":' + encoded(mid) + b',"type":' + encoded(kind)
    return prefix + (b"}" if data.startswith("}") else b"," + data.encode())


def model_fixture(work):
    sys.path.insert(0, str(REPO / "probes/opencode"))
    try:
        Mock = import_module("probe").Mock
    finally:
        sys.path.pop(0)

    class ImportModel(Mock):
        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            body = json.loads(raw)
            last = (body.get("messages") or [{}])[-1]
            text = last.get("content")
            if last.get("role") == "user" and isinstance(text, str):
                if ("into a structured summary" in text and "## Objective" in text
                        or text.startswith("The previous response did not fill in the required summary template.")):
                    return self.reply(body, [{"role": "assistant", "content": SUMMARY}], "stop")
                if text == "IMPORT_TOOL":
                    tools = {t["function"]["name"]: t["function"] for t in body.get("tools", [])}
                    name = "shell" if "shell" in tools else "bash"
                    properties = tools.get(name, {}).get("parameters", {}).get("properties", {})
                    args = {"command": "printf PROBE_TOOL", "description": "Print a probe marker",
                            "timeout": 1000, "workdir": str(work)}
                    arguments = {key: value for key, value in args.items() if not properties or key in properties}
                    call = {"index": 0, "id": "call_import_probe", "type": "function",
                            "function": {"name": name, "arguments": json.dumps(arguments)}}
                    return self.reply(body, [{"role": "assistant", "reasoning_content": "Check the tool before answering."},
                                             {"tool_calls": [call]}], "tool_calls")
            stream = self.rfile
            self.rfile = io.BytesIO(raw)
            try:
                super().do_POST()
            except (BrokenPipeError, ConnectionResetError):
                # The abort turn closes the model request while the fixture is held.
                pass
            finally:
                self.rfile = stream

        def reply(self, body, deltas, finish):
            self.requests.append({"body": body})
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for delta, reason in [(delta, None) for delta in deltas] + [({}, finish)]:
                packet = {"id": "chatcmpl-probe", "object": "chat.completion.chunk", "created": 1,
                          "model": "probe", "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
                if reason:
                    packet["usage"] = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
                self.wfile.write(b"data: " + encoded(packet) + b"\n\n")
            self.wfile.write(b"data: [DONE]\n\n")

    # The shared handler implements its hold controls on the base class.
    return cast(type[BaseHTTPRequestHandler], ImportModel), Mock


def capture(source, sid, Mock):
    session = f"/api/session/{sid}"

    def prompt(text, **parts):
        return api(source, session + "/prompt", {"text": text, **parts, "delivery": "queue"})

    def idle():
        poll(lambda: sid not in api(source, "/api/session/active"), 14, "waiting for session to become idle")

    notes = {}
    prompt("IMPORT_PLAIN user text")
    idle()
    actions = {
        "tool/reasoning": lambda: prompt("IMPORT_TOOL"),
        "image": lambda: prompt("IMPORT_IMAGE", files=[{"uri": "data:image/png;base64," + PNG,
                                                         "source": {"type": "inline"}}]),
    }
    for label, action in actions.items():
        try:
            action()
            idle()
        except (HTTPError, TimeoutError) as e:
            notes[label] = str(e)
    try:
        Mock.arrived.clear()
        Mock.release.clear()
        Mock.hold_next = True
        prompt("IMPORT_ABORT")
        if not Mock.arrived.wait(10):
            raise TimeoutError("provider never received the turn to abort")
        api(source, session + "/interrupt", {})
        idle()
    except (HTTPError, TimeoutError) as e:
        notes["abort"] = str(e)
    finally:
        Mock.hold_next = False
        Mock.release.set()
    try:
        api(source, session + "/compact", {"delivery": "queue"})
        idle()
    except (HTTPError, TimeoutError) as e:
        notes["compaction"] = str(e)
    return notes


def features(rows):
    parts = [part for row in rows for part in row.get("content", []) if isinstance(part, dict)]
    return {
        "user": any(row["type"] == "user" and "IMPORT_PLAIN" in row.get("text", "") for row in rows),
        "assistant": any(p.get("type") == "text" and p.get("text") for p in parts),
        "tool_result": any(p.get("type") == "tool" and p.get("state", {}).get("status") == "completed"
                           and "PROBE_TOOL" in json.dumps(p["state"]) for p in parts),
        "reasoning": any(p.get("type") == "reasoning" for p in parts),
        "image": any(PNG in json.dumps(row.get("files", [])) for row in rows),
        "compaction": any(row.get("summary") or (row["type"] == "compaction" and not row.get("error")) for row in rows),
        "abort": any("abort" in json.dumps(row.get("error", "")).lower() or row.get("finish") == "abort" for row in rows),
    }


def changed_content(before, after, path):
    if before == after:
        return []
    if isinstance(before, dict) and isinstance(after, dict):
        return [change for key in sorted(before.keys() | after.keys())
                for change in changed_content(before.get(key, "<absent>"), after.get(key, "<absent>"), f"{path}.{key}")]
    if isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        return [change for i, (left, right) in enumerate(zip(before, after))
                for change in changed_content(left, right, f"{path}[{i}]")]
    return [{"path": path, "before": repr(before)[:160], "after": repr(after)[:160]}]


def run(version, root, cache):
    handler, Mock = model_fixture(root / "work")
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as mock:
        worker = Thread(target=mock.serve_forever, daemon=True)
        worker.start()
        try:
            return measure(version, root, cache, Mock, f"http://127.0.0.1:{mock.server_port}")
        finally:
            mock.shutdown()
            worker.join()


def measure(version, root, cache, Mock, mock_url):
    work = root / "work"
    work.mkdir(parents=True)
    state = root / "source"
    with server(binary(version, cache), version, state, work, mock_url) as source:
        sid = api(source, "/api/session", {"location": {"directory": str(work)}, "model": MODEL})["id"]
        notes = capture(source, sid, Mock)
        raw_info = api(source, f"/api/session/{sid}")
    (root / "model-requests.json").write_bytes(encoded([request["body"] for request in Mock.requests]))
    original_schema, original, original_split = inspect_rows(state, sid)
    if not original:
        raise RuntimeError("source did not store any messages")
    hops = [v for v in ("2.3.2", "2.4.5") if tuple(map(int, v.split("."))) > tuple(map(int, version.split(".")))]
    schema, native, split = original_schema, original, original_split
    migration_hops = []
    for hop in hops:
        with server(binary(hop, cache), hop, state, work, mock_url) as upgraded:
            raw_info = api(upgraded, f"/api/session/{sid}")
        previous_schema = schema
        schema, native, split = inspect_rows(state, sid)
        if schema != previous_schema:
            migration_hops.append(hop)
    messages = [wire_record(*row) for row in native]
    row_values = list(map(json.loads, messages))
    for row in row_values:
        if row["type"] == "compaction" and row.get("error"):
            notes["compaction"] = row["error"]
        for part in row.get("content", []):
            if isinstance(part, dict) and part.get("type") == "tool" and part.get("state", {}).get("status") == "error":
                notes["tool_result"] = part["state"].get("error", part["state"])
    result = {"source": version, "hops": hops, "schema_changed_at": migration_hops,
              "bodies_changed": native != original or split != original_split, "messages": len(native),
              "split_parts": len(split), "features": features(row_values), "capture_errors": notes}
    body = (b'{"info":' + encoded(raw_info) + b',"messages":[' + b",".join(messages) + b'],"location":'
            + encoded({"directory": str(work)}) + b"}")
    (root / "import.json").write_bytes(body)
    with server(binary("2.4.6", cache), "2.4.6", root / "destination", work, mock_url) as destination:
        try:
            reply = api(destination, "/api/experimental/session/import", body)
        except HTTPError as e:
            return {**result, "outcome": "refused", "status": e.status, "error": e.body.decode(errors="replace")}
        differences: list[dict] = [{"split_parts_not_in_raw_rows": len(split)}] if split else []
        if reply.get("id") != sid:
            differences.append({"imported_id": reply.get("id"), "source_id": sid})
        path = f"/api/session/{sid}/message"
        try:
            readback = api(destination, path + "?limit=100&order=asc")
            (root / "readback.json").write_bytes(encoded(readback))
            if [r["id"] for r in readback] != [r["id"] for r in row_values]:
                differences.append({"list_ids": [r["id"] for r in readback], "source_ids": [r["id"] for r in row_values]})
            by_id = {r["id"]: r for r in readback}
            for expected in row_values:
                mid = expected["id"]
                try:
                    individual = api(destination, f"{path}/{quote(mid, safe='')}")
                except HTTPError as e:
                    differences.append({"id": mid, "detail_error": str(e)})
                    continue
                for label, actual in (("list", by_id.get(mid, {})), ("detail", individual)):
                    changed = changed_content(expected, actual, "$")
                    if changed:
                        differences.append({"id": mid, "read": label, "changes": changed})
        except HTTPError as e:
            differences.append({"list_error": str(e)})
    return {**result, "outcome": "read-back differs" if differences else "accepted", "differences": differences}
