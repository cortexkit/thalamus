#!/usr/bin/env python3
"""An OpenCode 2 stand-in used by lifecycle and login tests, not a model runner.

It answers `--version` as `opencode v<version>`, reads OPENCODE_PASSWORD, binds the port it
is told (0, so the kernel picks one) and announces it as OpenCode 2 does, serves authenticated
`/api/info` (its version and process id), `/global/health` as unauthenticated HTML and a
`/api/plugin` listing built from the configured plugin directory.

Started for the unattended logins (by its configuration file's name), it also serves the
sign-in routes. The option `logins` says what its plugins offer and what becomes of a login,
as {provider: {method: outcome}}, with these outcomes:

  complete, fail, expire   how the login ends, on the second question about it
  hold                     it never ends
  refuse                   the plugin refuses to begin it
  code                     it waits for a code
  key, command             methods of these types
  external, bad_external   a method of the type `external` that is accepted or refused
  die                      the server ends when it is asked for it

`login_server` is what becomes of that server itself: `fails` before it listens, or `silent`,
listening without a word. It notes its starts in `login_starts` and the requests about logins
in `login_requests`, one JSON object per line.
"""
import base64
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import TCPServer
import urllib.parse
import urllib.request

options = json.loads(Path(__file__).with_name("options.json").read_text())
version = options.get("version", "2.0.26")


def inherited_token():
    """Read the bridge token once from its inherited pipe and close it, as the plugin does."""
    fd = os.environ.get("THALAMUS_BRIDGE_TOKEN_FD")
    if fd is None:
        return None
    chunks = []
    while True:
        chunk = os.read(int(fd), 4096)
        if not chunk:
            break
        chunks.append(chunk)
    os.close(int(fd))
    return b"".join(chunks).decode()

args = sys.argv[1:]
if args == ["--version"]:
    print(("opencode v" + version) if options.get("version_prefix", True) else version)
    sys.exit(0)
assert args[0] == "serve"
assert args[args.index("--hostname") + 1] == "127.0.0.1"
port = int(args[args.index("--port") + 1])
root = Path(os.environ["HOME"]).parent
for_logins = Path(os.environ.get("OPENCODE_CONFIG", "")).name == "login-opencode.json"


def note(file, value):
    with open(root / file, "a") as notes:
        notes.write(json.dumps(value) + "\n")


if for_logins:
    note("login_starts", {"pid": os.getpid(), "args": args, "cwd": os.getcwd(), "env": dict(os.environ),
                          "config": Path(os.environ["OPENCODE_CONFIG"]).read_text()})
    # Plugins print what they like, on both streams.
    print("a plugin's words", os.environ.get("CONFIGURED_SECRET"), flush=True)
    print("a plugin's words", os.environ.get("CONFIGURED_SECRET"), file=sys.stderr, flush=True)
    if options.get("login_server") == "fails":
        sys.exit(3)
else:
    if (root / "login_starts").exists():
        # Whether a server for the logins is still there beside this one.
        starts = [json.loads(line) for line in (root / "login_starts").read_text().splitlines()]
        note("login_servers_left", [start["pid"] for start in starts if Path("/proc/%d" % start["pid"]).exists()])
    (root / "captured.json").write_text(json.dumps(dict(os.environ)))
    (root / "captured_cwd.txt").write_text(os.getcwd())
token = inherited_token()
if token is not None:
    (root / "token_read.json").write_text(json.dumps({"token": token}))
if options.get("launch_evidence") and not for_logins:
    # THALAMUS_BRIDGE_TOKEN here is the token the plugin side received through its pipe;
    # the environment no longer carries it.
    evidence = {"THALAMUS_BRIDGE_URL": os.environ.get("THALAMUS_BRIDGE_URL")}
    evidence["THALAMUS_BRIDGE_TOKEN"] = token
    Path(options["launch_evidence"]).write_text(json.dumps(evidence))
if options.get("tool_probe"):
    # Stand-in for a model-run shell tool started after the plugin loaded: it inherits the
    # server environment and every inheritable descriptor, as OpenCode's tools do.
    probe = subprocess.run(["/bin/sh", "-c", 'env; printf "FD_READ:"; cat <&"$THALAMUS_BRIDGE_TOKEN_FD" 2>&1; printf ":FD_END"'],
                           close_fds=False, capture_output=True, text=True, timeout=10)
    (root / "tool_probe.txt").write_text(probe.stdout + probe.stderr)
if options.get("tool_group"):
    # OpenCode 2 starts each shell tool detached in its own process group. The host leaves such
    # a tool running when it stops, so this one ends by itself.
    tool = subprocess.Popen(["sleep", "20"], start_new_session=True)
    (root / "tool.pid").write_text(str(tool.pid))
if options.get("ignore_term"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
print("fake startup stderr", file=sys.stderr, flush=True)
password_env = "OPENCODE_PASSWORD"
def startup_noise():
    if options.get("print_password"):
        secret = os.environ[password_env].encode()
        os.write(1, b"server password " + secret + b"\n")
        os.write(1, b"password=" + secret[:31])
        time.sleep(0.01)
        os.write(1, secret[31:] + b"\n")
        os.write(2, b"authorization=" + base64.b64encode(b"opencode:" + secret) + b"\n")
    remaining = options.get("spam_bytes", 0)
    while remaining:
        chunk = b"N" * min(remaining, 16384)
        remaining -= os.write(1, chunk)
    if options.get("spam_bytes", 0):
        print(flush=True)
password = options.get("password", os.environ[password_env])
started = time.monotonic()


def plugin_listing():
    """OpenCode 2's /api/plugin: empty until loaded, then built-ins and configured plugins."""
    if time.monotonic() - started < options.get("plugins_after", 0):
        return []
    listing = [{"id": "opencode.agent", "source": {"type": "builtin"}, "state": {"status": "active"}}]
    if time.monotonic() - started < options.get("bridge_after", 0):
        return listing
    state = options.get("plugin_state", "active")
    if state == "absent":
        return listing
    config = json.loads(Path(os.environ["OPENCODE_CONFIG"]).read_text())
    for uri in config.get("plugin", []):
        directory = urllib.request.url2pathname(uri[len("file://"):])
        if Path(directory).name == options.get("hide_plugin"):
            misses = root / "plugin_hidden_count"
            count = int(misses.read_text()) if misses.exists() else 0
            misses.write_text(str(count + 1))
            continue
        if state == "active":
            entry = {"id": options.get("plugin_id", "thalamus"),
                     "source": {"type": "local", "path": directory + "/" + options.get("plugin_entry", "server.mjs")},
                     "state": {"status": "active"}}
            served = root / "plugin_active_served"
            if not served.exists():
                served.write_text(str(time.monotonic() - started))
        else:
            entry = {"source": {"type": "local", "path": directory},
                     "state": {"status": state, "error": "Plugin must export a default definition"}}
        listing.append(entry)
    return listing


LOGINS = options.get("logins", {})
TYPES = {"key": "key", "command": "command", "external": "external", "bad_external": "external"}
attempts = {}


def integrations():
    """The providers with their methods: none until the plugins are loaded."""
    if not plugin_listing():
        return []
    return [{"id": provider, "name": provider, "connections": [],
             # A provider's own key method has no id.
             "methods": [({} if outcome == "key" else {"id": method})
                         | {"type": TYPES.get(outcome, "oauth"), "label": method}
                         for method, outcome in methods.items()]}
            for provider, methods in LOGINS.items()]


def sign_in(method, path, body):
    """The status and body of a request about a login."""
    route = urllib.parse.urlsplit(path)
    location = urllib.parse.parse_qs(route.query).get("location[directory]")
    note("login_requests", {"method": method, "path": route.path, "location": location, "body": body})
    _, _, _, provider, _, kind, *attempt = map(urllib.parse.unquote, route.path.split("/"))
    refused = {"_tag": "UnknownError", "message": "refused " + os.environ.get("CONFIGURED_SECRET", "")}
    if attempt:
        outcome = attempts[attempt[0]]
        if method == "DELETE":
            return 204, None
        outcome["asked"] += 1
        status = {"complete": "complete", "fail": "failed", "expire": "expired"}.get(outcome["ends"], "pending")
        return 200, {"data": {"status": status if outcome["asked"] > 1 else "pending", "message": refused["message"]}}
    ends = LOGINS.get(provider, {}).get(body["methodID"])
    if ends == "die":
        os._exit(1)
    if kind == "external":
        return (204, None) if ends == "external" else (400, refused)
    if ends in (None, "refuse"):
        return 500, refused
    if ends == "hold":
        (Path.cwd() / "login_pid").write_text(str(os.getpid()))
    name = "con_%d" % len(attempts)
    attempts[name] = {"ends": ends, "asked": 0}
    return 200, {"data": {"attemptID": name, "url": "", "instructions": "", "mode": "code" if ends == "code" else "auto"}}


auth = "Basic " + base64.b64encode(("opencode:" + password).encode()).decode()


class LoopbackServer(HTTPServer):
    def server_bind(self):
        # HTTPServer looks up its own hostname between bind and listen. Hosted
        # macOS runners can take longer than the startup budget on this lookup.
        # This fixture only needs the numeric loopback address and assigned port.
        TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        assert isinstance(host, str)
        self.server_name, self.server_port = host, port


class Health(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        if self.path == "/global/health":
            # OpenCode 2 serves its web app here, with no credentials and no JSON.
            body = b"<!doctype html><title>OpenCode</title>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.headers.get("Authorization") != auth:
            self.send_response(401)
            self.end_headers()
            return
        server_version = options.get("server_version", version)
        if for_logins and "/connect/" in self.path:
            self.answer_login()
            return
        route = self.path.split("?")[0]
        if self.path == "/api/info":
            body = {"version": server_version, "pid": os.getpid()}
        elif for_logins and route == "/api/integration":
            body = {"data": integrations()}
        elif route == "/api/plugin":
            body = {"location": {"directory": os.getcwd()}, "data": plugin_listing()}
        else:
            self.send_response(404)
            self.end_headers()
            return
        body = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def answer_login(self):
        if self.headers.get("Authorization") != auth:
            self.send_response(401)
            self.end_headers()
            return
        sent = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        status, body = sign_in(self.command, self.path, json.loads(sent) if sent else None)
        self.send_response(status)
        if body is not None:
            body = json.dumps(body).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body is not None:
            self.wfile.write(body)

    do_POST = do_DELETE = answer_login

if options.get("bind_gate"):
    # Stop between being told a port and binding it, so a test can take that port first,
    # as any other process could in that moment. The test opens the gate by creating it.
    (root / "told_port").write_text(str(port))
    while not (root / "bind_gate").exists():
        time.sleep(0.01)
# The port is 0 unless a test passes another: the server then binds a free port of the
# kernel's choosing and announces it on stdout, as OpenCode 2 does.
server = LoopbackServer(("127.0.0.1", port), Health)
# `announce_port` makes the announcement name another listener's port instead, for a
# test of what readiness does when the announced port isn't this server's.
announced = options.get("announce_port", server.server_port)
if not (for_logins and options.get("login_server") == "silent"):
    print("server listening on http://127.0.0.1:%d" % announced, flush=True)
startup_noise()
time.sleep(options.get("delay", 0))
server.serve_forever()
