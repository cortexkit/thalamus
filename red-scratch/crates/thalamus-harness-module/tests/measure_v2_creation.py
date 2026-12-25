#!/usr/bin/env python3
"""Measure OpenCode 2.0.26 session-created events in scratch HOME/state on an ephemeral
port, without sending any prompt or using the operator's running server.
"""
import json
import sys
import tempfile
import time
from pathlib import Path

import importlib.util

spec = importlib.util.spec_from_file_location("probe_host", Path(__file__).resolve().parents[3] / "probes/opencode2/host.py")
assert spec is not None and spec.loader is not None
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
Host, Model, listener_9999 = probe.Host, probe.Model, probe.listener_9999

PLUGIN = '''import { appendFileSync } from "node:fs";
export default { id: "creation-measure", async setup(ctx) {
 const log = value => appendFileSync(process.env.PROBE_PLUGIN_LOG, JSON.stringify(value) + "\\n");
 log({subscribe: String(ctx.event.subscribe)});
 void (async () => { for await (const event of ctx.event.subscribe()) log({event}); })().catch(error => log({error: String(error)}));
} };
'''

before = listener_9999()
with tempfile.TemporaryDirectory(prefix="thalamus-creation-measure-") as root:
    plugin = Path(root) / "server.mjs"
    plugin.write_text(PLUGIN)
    host = Host(sys.argv[1], plugin=plugin)
    try:
        host.start()
        print(host.request("GET", "/api/plugin"))
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if host.plugin_log.exists():
                break
            time.sleep(0.02)
        ids = []
        for _ in range(2):
            status, _, row = host.request("POST", "/api/session", {"title": "Creation measurement"})
            assert status == 200, row
            ids.append(row["data"]["id"])
        time.sleep(0.3)
        if not host.plugin_log.exists():
            print(host.log_path.read_text()[-8000:])
        rows = [json.loads(line) for line in host.plugin_log.read_text().splitlines()]
        events = [row["event"] for row in rows if "event" in row and row["event"]["type"] == "session.created"]
        assert len(events) == len(ids), "one creation event is required per opened session"
        assert {event["data"]["sessionID"] for event in events} == set(ids)
        print(json.dumps({"session_ids": ids, "creation_events": events, "provider_requests": len(Model.requests), "checks": 4}, indent=2))
        assert not Model.requests
    finally:
        host.stop()
        host.cleanup()
assert before == listener_9999()
