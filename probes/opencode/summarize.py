#!/usr/bin/env python3
"""Render bounded evidence from the probe's own captured output."""
import ast
import json
import sys

for line in open(sys.argv[1]):
    key, _, raw = line.partition(" ")
    if key.endswith("_EVENTS") and key != "NATIVE_EVENTS":
        rows = json.loads(raw)
        first = rows[0]["time"] if rows else 0
        print(key)
        for row in rows:
            data = row["data"]
            prop = data.get("properties", {})
            if data["type"] in ("session.status", "session.idle", "session.error", "message.updated", "message.part.updated"):
                info = prop.get("info", prop.get("part", {}))
                print(" ", round((row["time"] - first) * 1000, 2), data["type"],
                      json.dumps({k: v for k, v in {**info, **prop}.items() if k in ("role", "type", "finish", "error", "status", "text", "state")}, ensure_ascii=False))
    elif key == "WIRE_REQUESTS":
        for i, entry in enumerate(json.loads(raw)):
            body = entry["body"]
            messages = [m for m in body.get("messages", []) if m["role"] != "system"]
            print("WIRE", i, json.dumps(messages, ensure_ascii=False))
    elif key == "NATIVE_EVENTS":
        for row in json.loads(raw):
            print("NATIVE", json.dumps(row["data"], ensure_ascii=False))
    elif key.endswith("_HISTORY") and raw.startswith("["):
        _, messages = json.loads(raw)
        print(key, json.dumps([{ "role": m["info"]["role"], "id": m["info"]["id"], "finish": m["info"].get("finish"),
                                "error": m["info"].get("error"), "texts": [p.get("text") for p in m["parts"] if p["type"] == "text"]} for m in messages], ensure_ascii=False))
    elif key in ("HOOK_COUNTS", "HOOK_SURFACES", "READY", "SHUTDOWN", "SCRATCH_REMOVED", "OPERATOR_BEFORE", "OPERATOR_AFTER", "VERSION", "SCENARIOS_COMPLETE") or (
            not key.startswith(("ROUTE", "SCHEMA", "SERVER_LOG", "PLUGIN_FINAL", "timestamp=", '{"', "opencode", "Warning:")) and key.isupper()):
        print(line.rstrip()[:1600])
