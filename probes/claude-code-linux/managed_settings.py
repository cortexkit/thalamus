#!/usr/bin/env python3
"""Measure managed policy against a hosted Claude Code 2.1.318 launch on Linux.

Fetch the binary with fetch.sh first. All credentials below are inert probe strings.
The only filesystem redirect is /etc/claude-code -> each case's policy directory.
Raw requests, stdout, stderr, settings and session journals go under --out.
"""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import queue
import shlex
import signal
import subprocess
import sys
import threading
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast


REPO = Path(__file__).resolve().parents[2]
MARKER = '<thalamus-marker id="managed-policy-probe" checkpoint="1"/>'
TOOL = "mcp__thalamus__echo"
CLAUDE_SHA256 = "708c77b204db30086ff6f1ed34577bda03e1be74ced80557cbf7b54249ebf0bd"


def prepare_proot(root):
    """Extract hash-pinned Debian packages without installing anything system-wide."""
    packages = [
        ("p/proot/proot_5.4.0-3_amd64.deb", "bebc55a4461cb6cf3063f8248aa2c93f12e2426d054cc85e42271b349d2f514f"),
        ("t/talloc/libtalloc2_2.3.1-2+b1_amd64.deb", "9a870146bfb43e8104a8fe4b2e395c65c8ca2fe30bc617e3a2ec51968b2255da"),
    ]
    root.mkdir(parents=True, exist_ok=True)
    for package, sha in packages:
        dest = root / Path(package).name
        if not dest.exists():
            dest.write_bytes(urllib.request.urlopen("https://deb.debian.org/debian/pool/main/" + package,
                                                  timeout=30).read())
        if hashlib.sha256(dest.read_bytes()).hexdigest() != sha:
            raise SystemExit(f"Wrong SHA256 for {dest}")
        subprocess.run(["dpkg-deb", "-x", str(dest), str(root / "root")], check=True)
    return root / "root/usr/bin/proot", root / "root/usr/lib/x86_64-linux-gnu"

def dump(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def load_standin():
    spec = importlib.util.spec_from_file_location(
        "managed_probe_standin", REPO / "probes/claude-code-spike/standin.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


STANDIN = load_standin()


class ProbeServer(ThreadingHTTPServer):
    state: Any
    log: Path
    lock: Any


class Model(STANDIN.Handler):
    def _headers(self):
        # The shared stand-in redacts credentials; these are deliberately inert
        # strings, and credential precedence is the quantity being measured.
        return {k.lower(): v for k, v in self.headers.items()}

    def pick_step(self, body, kind):
        if kind == "compaction-summary":
            return {"text": "STANDIN_COMPACTION_SUMMARY"}, "fixed"
        messages = body.get("messages", [])
        results = [b for m in messages for b in m.get("content", [])
                   if isinstance(b, dict) and b.get("type") == "tool_result"]
        if results:
            return {"text": "STANDIN_TURN_DONE"}, "fixed"
        return {"tools": [{"name": TOOL, "input": {"text": "managed-policy-echo"}}]}, "fixed"


class MCP(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        self.send_error(405)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("content-length", "0")))
        body = json.loads(raw)
        server = cast(ProbeServer, self.server)
        with server.lock:
            with server.log.open("a") as out:
                out.write(json.dumps({"headers": dict(self.headers), "body": body}) + "\n")
        method = body.get("method")
        if "id" not in body:
            self.send_response(202)
            self.end_headers()
            return
        if method == "initialize":
            result = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                      "serverInfo": {"name": "managed-policy-probe", "version": "1"}}
        elif method == "tools/list":
            result = {"tools": [{"name": "echo", "description": "Echo inert probe text.",
                       "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}},
                                       "required": ["text"]}}]}
        elif method == "tools/call":
            result = {"content": [{"type": "text", "text": "MCP_ECHO_EXECUTED"}]}
        else:
            result = {}
        data = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def server(handler, out):
    out.mkdir(parents=True)
    instance = ProbeServer(("127.0.0.1", 0), handler)
    instance.daemon_threads = True
    if handler is Model:
        instance.state = STANDIN.State(out, None, None)
    else:
        instance.log = out / "requests.jsonl"
        instance.lock = threading.Lock()
    threading.Thread(target=instance.serve_forever, daemon=True).start()
    return instance


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def user_line(text):
    return json.dumps({"type": "user", "message": {"role": "user", "content": text},
                       "parent_tool_use_id": None, "session_id": "", "uuid": str(uuid.uuid4())})


def run_case(binary, proot, proot_libraries, out, name, settings, compact=False):
    folder = out / name
    for child in ["home", "config", "tmp", "project", "policy"]:
        (folder / child).mkdir(parents=True)
    primary = server(Model, folder / "primary")
    secondary = server(Model, folder / "secondary")
    mcp = server(MCP, folder / "mcp")
    settings = settings(folder, secondary.server_port)
    dump(folder / "policy/managed-settings.json", settings)
    helper = folder / "helper.sh"
    helper.write_text(f"#!/bin/sh\nprintf 'HELPER_RAN\\n' >> {shlex.quote(str(folder / 'helper-ran.txt'))}\nprintf 'managed-helper-key\\n'\n")
    helper.chmod(0o700)
    (folder / "system-prompt.txt").write_text("Call the echo tool once, then answer briefly.")
    dump(folder / "selection.json", {"model": "claude-sonnet-4-5-20250929", "effort": "low"})
    dump(folder / "mcp-config.json", {"mcpServers": {"thalamus": {
        "type": "http", "url": f"http://127.0.0.1:{mcp.server_port}/mcp",
        "headers": {"x-thalamus-token": "inert-mcp-secret"}, "alwaysLoad": True}}})
    home = folder / "home"
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"), "XDG_DATA_HOME": str(home / ".local/share"),
        "XDG_STATE_HOME": str(home / ".local/state"), "XDG_CACHE_HOME": str(home / ".cache"),
        "TMPDIR": str(folder / "tmp"), "CLAUDE_CONFIG_DIR": str(folder / "config"),
        "THALAMUS_RUN_SELECTION": str(folder / "selection.json"), "DISABLE_AUTO_COMPACT": "1",
        "CLAUDE_CODE_ELEGANT_MEADOW": "1", "DISABLE_AUTOUPDATER": "1", "DISABLE_TELEMETRY": "1",
        "DISABLE_ERROR_REPORTING": "1", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        "CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH": "1000000",
        "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{primary.server_port}",
        "ANTHROPIC_API_KEY": f"launch-secret-{uuid.uuid4()}",
    }
    args = [str(binary), "-p", "--input-format", "stream-json", "--output-format", "stream-json",
            "--verbose", "--tools", "", "--strict-mcp-config", "--setting-sources", "",
            "--mcp-config", str(folder / "mcp-config.json"),
            "--system-prompt-file", str(folder / "system-prompt.txt"), "--permission-mode", "dontAsk",
            "--plugin-dir", str(REPO / "claude-code-plugin/thalamus"), "--allowedTools", "mcp__thalamus",
            "--model", "claude-sonnet-4-5-20250929", "--session-id", str(uuid.uuid4())]
    dump(folder / "launch.json", {"argv": args, "env": env, "cwd": str(folder / "project")})
    # env -i runs inside PRoot: no tracer settings or ambient credentials reach Claude.
    command = [str(proot), "-v", "1", "-b", f"{folder / 'policy'}:/etc/claude-code",
               "/usr/bin/env", "-i", *[f"{k}={v}" for k, v in env.items()], *args]
    tracer_env = {"PATH": env["PATH"], "TMPDIR": env["TMPDIR"], "PROOT_NO_SECCOMP": "1",
                  "LD_LIBRARY_PATH": str(proot_libraries)}
    events = queue.Queue()
    process = subprocess.Popen(command, cwd=folder / "project", env=tracer_env, text=True,
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               start_new_session=True)
    assert process.stdin is not None and process.stdout is not None and process.stderr is not None

    def drain(stream, dest, parse=False):
        with dest.open("w") as log:
            for line in stream:
                log.write(line)
                log.flush()
                if parse:
                    try:
                        events.put(json.loads(line))
                    except json.JSONDecodeError:
                        pass
        if parse:
            events.put({"type": "eof"})

    readers = [threading.Thread(target=drain, args=(process.stdout, folder / "stdout.jsonl", True)),
               threading.Thread(target=drain, args=(process.stderr, folder / "stderr.txt"))]
    for reader in readers:
        reader.start()
    phases = []
    timed_out = False
    try:
        prompts = ["Run the managed policy echo probe."]
        if compact:
            prompts += [f"/compact {MARKER}", "After compaction, run the echo probe."]
        with (folder / "stdin.jsonl").open("w") as stdin_log:
            for prompt in prompts:
                line = user_line(prompt)
                stdin_log.write(line + "\n")
                stdin_log.flush()
                process.stdin.write(line + "\n")
                process.stdin.flush()
                while True:
                    event = events.get(timeout=35)
                    if event.get("type") in ("result", "eof"):
                        phases.append(event)
                        break
                if phases[-1].get("type") == "eof":
                    break
        process.stdin.close()
        process.wait(timeout=10)
    except (queue.Empty, subprocess.TimeoutExpired):
        timed_out = True
    except BrokenPipeError:
        pass
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        for reader in readers:
            reader.join()
        for instance in [primary, secondary, mcp]:
            instance.shutdown()
            instance.server_close()
    requests = {}
    for label in ["primary", "secondary"]:
        entries = rows(folder / label / "requests.jsonl")
        requests[label] = [{"path": e["path"], "kind": e.get("kind"),
                            "headers": e["headers"], "body": json.loads(e["body"])}
                           for e in entries if e.get("method") == "POST"]
    mcp_calls = [e for e in rows(folder / "mcp/requests.jsonl") if e["body"].get("method") == "tools/call"]
    result = {"case": name, "settings": settings, "exit": process.returncode, "timed_out": timed_out,
              "phases": phases, "requests": requests, "mcp_calls": mcp_calls,
              "helper_ran": (folder / "helper-ran.txt").exists(),
              "journals": {str(p.relative_to(folder)): rows(p) for p in (folder / "config").rglob("*.jsonl")}}
    dump(folder / "result.json", result)
    print(json.dumps({k: result[k] for k in ["case", "settings", "exit", "timed_out", "helper_ran"]}
                     | {"mcp_calls": len(mcp_calls), "requests": {k: len(v) for k, v in requests.items()},
                        "phases": [{"type": p["type"], "subtype": p.get("subtype"),
                                    "result": p.get("result")} for p in phases]}), flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--claude", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--proot", type=Path, help="PRoot 5.4; otherwise fetch hash-pinned Debian packages")
    parser.add_argument("--proot-library-dir", type=Path, help="Directory containing libtalloc.so.2")
    parser.add_argument("--cases", help="Comma-separated case names; default all")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("This probe must run on the Linux build runner, never on the host Mac")
    binary, out = args.claude.resolve(), args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    binary_sha = hashlib.sha256(binary.read_bytes()).hexdigest()
    if binary_sha != CLAUDE_SHA256:
        raise SystemExit(f"Wrong binary SHA256: {binary_sha}")
    version = subprocess.check_output([str(binary), "--version"], text=True,
                                     env={"PATH": "/usr/bin:/bin", "HOME": str(out)}).strip()
    if version != "2.1.318 (Claude Code)":
        raise SystemExit(f"Unexpected Claude Code: {version}")
    if bool(args.proot) != bool(args.proot_library_dir):
        parser.error("--proot and --proot-library-dir must be supplied together")
    if args.proot:
        proot, libraries = args.proot.resolve(), args.proot_library_dir.resolve()
    else:
        proot, libraries = prepare_proot(REPO / "target/scratch/claude-code-managed-settings-proot")
    dump(out / "provenance.json", {"version": version, "binary": str(binary),
         "binary_sha256": binary_sha, "python": sys.version, "proot": str(proot),
         "proot_sha256": hashlib.sha256(proot.read_bytes()).hexdigest()})
    cases = [
        ("baseline", lambda f, p: {}, False),
        ("deny-server", lambda f, p: {"permissions": {"deny": ["mcp__thalamus"]}}, False),
        ("env-base-url", lambda f, p: {"env": {"ANTHROPIC_BASE_URL": f"http://127.0.0.1:{p}"}}, False),
        ("env-api-key", lambda f, p: {"env": {"ANTHROPIC_API_KEY": "managed-api-key"}}, False),
        ("env-auth-token", lambda f, p: {"env": {"ANTHROPIC_AUTH_TOKEN": "managed-auth-token"}}, False),
        ("env-both-credentials", lambda f, p: {"env": {"ANTHROPIC_API_KEY": "managed-api-key",
                                                       "ANTHROPIC_AUTH_TOKEN": "managed-auth-token"}}, False),
        ("api-key-helper", lambda f, p: {"apiKeyHelper": f"/bin/sh {shlex.quote(str(f / 'helper.sh'))}"}, False),
        ("compact-baseline", lambda f, p: {}, True),
        ("disable-all-hooks", lambda f, p: {"disableAllHooks": True}, True),
        ("deny-wildcard", lambda f, p: {"permissions": {"deny": ["mcp__*"]}}, False),
        ("deny-exact", lambda f, p: {"permissions": {"deny": [TOOL]}}, False),
        ("force-claudeai", lambda f, p: {"forceLoginMethod": "claudeai"}, False),
        ("force-console", lambda f, p: {"forceLoginMethod": "console"}, False),
        ("force-gateway", lambda f, p: {"forceLoginMethod": "gateway"}, False),
        ("force-org", lambda f, p: {"forceLoginOrgUUID": "00000000-0000-4000-8000-00000000000a"}, False),
        ("providers-empty", lambda f, p: {"allowedProviders": []}, False),
        ("providers-anthropic", lambda f, p: {"allowedProviders": ["anthropic"]}, False),
        ("providers-custom", lambda f, p: {"allowedProviders": ["customEndpoint"]}, False),
    ]
    selected = set(args.cases.split(",")) if args.cases else {c[0] for c in cases}
    unknown = selected - {c[0] for c in cases}
    if unknown:
        parser.error(f"Unknown cases: {sorted(unknown)}")
    results = [run_case(binary, proot, libraries, out, name, settings, compact)
               for name, settings, compact in cases if name in selected]
    dump(out / "results.json", results)
    by_name = {r["case"]: r for r in results}
    for result in results:
        if result["timed_out"]:
            raise SystemExit(f"Incomplete measurement: {result['case']}")
    if "baseline" in by_name and "deny-server" in by_name:
        assert len(by_name["baseline"]["mcp_calls"]) == 1, "baseline must really execute the tool"
        assert not by_name["deny-server"]["mcp_calls"], "managed deny must really block the tool"
        assert by_name["baseline"]["exit"] == 0, "baseline must finish normally"
        print("PASS: 3 control assertions: baseline executes one MCP tool, managed deny blocks it, baseline exits 0")
    print(f"Captured {len(results)} cases under {out}")


if __name__ == "__main__":
    main()
