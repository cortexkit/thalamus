#!/usr/bin/env python3
"""Learn the running server's shapes before the rehearsal: schema, routes, the rows a
real turn, an image turn and a server-run compaction leave behind, and what the
stand-in model receives. Prints JSON lines; writes only under --root."""

import argparse
import json
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from harness import Server, emit, provider_config, readonly, schema, session_rows  # noqa: E402
from standin import StandIn  # noqa: E402

# A 1x1 PNG, so the image turn carries a real image attachment.
PNG = ("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==")


def resolve(spec, node, depth=0):
    if depth > 6:
        return "..."
    if isinstance(node, dict):
        if "$ref" in node:
            name = node["$ref"].split("/")[-1]
            return {"$ref": name, "=": resolve(spec, spec["components"]["schemas"].get(name, {}), depth + 1)}
        return {k: resolve(spec, v, depth + 1) for k, v in node.items()}
    if isinstance(node, list):
        return [resolve(spec, v, depth + 1) for v in node]
    return node


def dump_rows(server, sid, label):
    with readonly(server.db()) as connection:
        for table in ("session_v2", "session_message", "session_part", "event_sequence", "event",
                      "session_inbox", "blob_ref", "blob", "instruction_state", "instruction_blob",
                      "instruction_entry", "project", "project_directory", "worktree", "workspace"):
            try:
                rows = [dict(r) for r in connection.execute(f'SELECT * FROM "{table}"')]
            except Exception as exc:  # table may not exist in this build
                emit("rows_error", label=label, table=table, error=str(exc))
                continue
            for row in rows:
                for key, value in row.items():
                    if isinstance(value, bytes):
                        row[key] = f"<{len(value)} bytes>"
                    elif isinstance(value, str) and len(value) > 1500:
                        row[key] = value[:1500] + f"...<{len(value)} chars>"
            emit("rows", label=label, table=table, session=sid, rows=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    standin = StandIn().start()
    server = Server(args.binary, args.root / "discover", provider_config(standin.port))
    try:
        server.start()
        for name, sql in schema(server.db()).items():
            emit("schema", name=name, sql=sql)
        with readonly(server.db()) as connection:
            emit("pragmas", journal_mode=connection.execute("PRAGMA journal_mode").fetchone()[0],
                 foreign_keys=connection.execute("PRAGMA foreign_keys").fetchone()[0])
        spec = server.call("GET", "/openapi.json")
        for path, methods in spec["paths"].items():
            for method, detail in methods.items():
                emit("route", method=method, path=path, op=detail.get("operationId"),
                     summary=detail.get("summary"))
                if any(word in path for word in ("/prompt", "/compact", "/wait", "/active", "/status")) \
                        or (path == "/api/session" and method == "post") \
                        or (path == "/api/session/{sessionID}" and method in ("get", "patch")) \
                        or (path == "/api/session" and method == "get"):
                    emit("route_detail", method=method, path=path,
                         parameters=resolve(spec, detail.get("parameters")),
                         request=resolve(spec, detail.get("requestBody")))
        for name in ("PromptInput.FileAttachment", "Prompt.AgentAttachment"):
            emit("component", name=name, schema=resolve(spec, spec["components"]["schemas"].get(name)))
        sid = server.create_session("discover plain")
        emit("session_get", value=server.call("GET", f"/api/session/{sid}"))
        mid, answer, seconds = server.turn(sid, "FIRST_PROMPT hello")
        emit("turn", sid=sid, mid=mid, seconds=seconds, answer=answer)
        emit("standin_requests", requests=standin.since(0))
        mark = standin.count()
        try:
            mid, answer, seconds = server.turn(sid, "IMAGE_PROMPT look", files=[
                {"uri": "data:image/png;base64," + PNG, "source": {"type": "inline"}}])
            emit("turn_image", sid=sid, mid=mid, seconds=seconds, answer=answer)
        except AssertionError as exc:
            emit("turn_image_failed", error=str(exc))
        emit("standin_requests", requests=standin.since(mark))
        dump_rows(server, sid, "after-image-turn")
        emit("session_rows", rows=session_rows(server.db(), sid))
        mark = standin.count()
        record, value = server.request("POST", f"/api/session/{sid}/compact",
                                       {"id": "msg_compactdiscover0000000000000", "delivery": "queue"})
        emit("compact", **record, response=value)
        time.sleep(3)
        emit("standin_requests", label="compaction", requests=standin.since(mark))
        dump_rows(server, sid, "after-compact")
        mark = standin.count()
        mid, answer, seconds = server.turn(sid, "AFTER_COMPACT prompt")
        emit("turn_after_compact", mid=mid, seconds=seconds)
        emit("standin_requests", label="after-compact", requests=standin.since(mark))
        listing = server.call("GET", "/api/session?limit=10")
        emit("listing", value=listing)
        for path in (f"/api/session/{sid}/context", "/api/session/active",
                     f"/api/session/{sid}/message?limit=3&order=desc"):
            record, value = server.request("GET", path)
            emit("read", **record, value=value)
    finally:
        server.stop()
        standin.stop()
        emit("log_tail", text=server.log_text()[-20000:])


if __name__ == "__main__":
    main()
