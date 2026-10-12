#!/usr/bin/env python3
"""Measure x-opencode-directory and create-time location on scratch OpenCode hosts,
using private HOME/state and zero model requests instead of an operator's running server.
"""
import json
import sys
import tempfile
import urllib.request
from pathlib import Path

import importlib.util

spec = importlib.util.spec_from_file_location("probe_host", Path(__file__).resolve().parents[3] / "probes/opencode2/host.py")
assert spec is not None and spec.loader is not None
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)
Host, Model, listener_9999 = probe.Host, probe.Model, probe.listener_9999

class ScopedHost(Host):
    def env(self):
        env = super().env()
        env.pop("OPENCODE_DISABLE_PROJECT_CONFIG", None)
        env["OPENCODE_DISABLE_DEFAULT_PLUGINS"] = "true"
        return env

before = listener_9999()
v2 = sys.argv[2] == "v2"
with tempfile.TemporaryDirectory(prefix="thalamus-root-measure-") as scratch:
    root = Path(scratch)
    project = root / "project-a"
    project.mkdir()
    (project / "marker.txt").write_text("PROJECT_A_FILE")
    (project / "opencode.json").write_text(json.dumps({"model": "probe/root-a"}))
    host = ScopedHost(sys.argv[1], password_env="OPENCODE_PASSWORD" if v2 else "OPENCODE_SERVER_PASSWORD")
    try:
        host.start(ready_path="/api/info" if v2 else "/global/health")
        (host.root / "work/marker.txt").write_text("PRIVATE_HOST_FILE")
        def request(method, path, body=None):
            headers = host.headers()
            headers["x-opencode-directory"] = str(project)
            data = None if body is None else json.dumps(body).encode()
            with urllib.request.urlopen(urllib.request.Request(host.base + path, data=data, headers=headers, method=method), timeout=20) as reply:
                raw = reply.read().decode()
                try:
                    return json.loads(raw)
                except ValueError:
                    return raw
        session = request("POST", "/api/session" if v2 else "/session", {"title": "Root measurement", **({"location": {"directory": str(project)}} if v2 else {})})
        file = request("GET", "/api/fs/read/marker.txt" if v2 else "/file/content?path=marker.txt")
        config = request("GET", "/api/config" if v2 else "/config")
        print(json.dumps({"lane":sys.argv[2],"project":str(project),"session":session,"file":file,"config":config,"provider_requests":len(Model.requests)}, indent=2))
        assert "PROJECT_A_FILE" in json.dumps(file), "project header did not select A's file"
        assert "PRIVATE_HOST_FILE" not in json.dumps(file)
        assert "root-a" in json.dumps(config), "project header did not select A's config"
        actual = session["data"]["location"]["directory"] if v2 else session["directory"]
        assert Path(actual).resolve() == project.resolve(), "session was not created in A"
        assert not Model.requests
    finally:
        host.stop()
        host.cleanup()
assert before == listener_9999()
