#!/usr/bin/env python3
"""Replay captured Claude Code requests through a private copy of the production
full-array gateway stack and report counts and checksums only.

Each run builds a throwaway stack in a fresh private directory:

  * a subc daemon (`ck-subc` from the production line's pinned subconscious rev),
  * the Magic Context module under test, with a throwaway copy of a context
    fixture (or a fresh store it initialises itself),
  * the production gateway (`ck-thalamus` built from the production checkout),
  * a loopback fake Anthropic upstream that records what the gateway forwards
    and answers each request with a minimal valid SSE stream.

The wiring is the production line's own: the real-daemon tests
(crates/thalamus-module/tests/real_daemon_e2e.rs) and the hermetic e2e stack
(e2e/subc.jsonc, e2e/run.sh) at 564b907 write a `subc.jsonc` that supervises
`thalamus` and `magic-context`, point XDG_CONFIG_HOME, XDG_RUNTIME_DIR and
XDG_DATA_HOME into the rig, set SUBC_PORT=0, and send the gateway upstream with
AIPROXY_UPSTREAM_HTTP. `proxy.status` is read with that checkout's own
`subc-query` example.

Every launched binary is a copy named `ckdev-*` inside the private directory,
never a `ck-*` name and never under `target/`. The private directory, copied
store, forwarded bodies and logs are deleted at exit, including on failure.
Nothing reaches the live daemon, its stores, port 8378 or port 9999.

Commands:
  run      one MC binary          -> one report
  compare  --baseline/--candidate -> two reports and their diff
  diff     two report files       -> their diff
"""

from __future__ import annotations

import argparse
import http.client
import http.server
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import cast

sys.path.insert(0, str(Path(__file__).resolve().parent))
import report as rep  # noqa: E402

FORBIDDEN_PORTS = (8378, 9999)
MESSAGES_PATH = "/v1/messages"
# Header values a capture stores redacted. Authorization is replaced on every turn
# (the fake upstream needs no credential); a redacted instance token is replaced
# with a stable per-session token, because the gateway treats a turn carrying a
# valid token as a wrapper-managed conversation and the production traffic had one.
REDACTED = "<redacted>"
TOKEN_CHARSET = re.compile(r"[A-Za-z0-9._-]{1,128}")
DROPPED_HEADERS = ("host", "content-length", "connection", "accept-encoding", "transfer-encoding")
SCRUBBED_ENV_PREFIXES = ("SUBC_", "AIPROXY_", "MAGIC_CONTEXT_", "ANTHROPIC_", "OPENAI_", "BROCA_",
                         "THALAMUS_", "CK_", "CORTEXKIT_", "CLAUDE_")


def log(message):
    print("[cc-legacy-replay] " + message, file=sys.stderr, flush=True)


# ---------------------------------------------------------------------------
# Captures


def load_captures(root: Path):
    """Captured Messages API turns, grouped by session, each session in order.

    Order within a session is the capture's own (received time, then exchange id);
    sessions follow the order of their first request. Anything that is not a POST
    to the Messages API with a JSON messages array is skipped and counted by reason.
    """
    sessions, skipped = {}, {}
    metas = sorted(root.glob("*-req-meta.json"))
    for path in metas:
        try:
            meta = json.loads(path.read_bytes())
            pairs = [(str(k), str(v)) for k, v in meta["headers"]]
            lower = {k.lower(): v for k, v in pairs}
            body_path = path.with_name(path.name[:-len("-req-meta.json")] + "-req-body")
            raw = body_path.read_bytes()
        except (OSError, ValueError, KeyError, TypeError):
            rep._bump(skipped, "unreadable")
            continue
        sid = lower.get("x-claude-code-session-id")
        req_path = str(meta.get("path", ""))
        if meta.get("method") != "POST" or req_path.split("?", 1)[0] != MESSAGES_PATH:
            rep._bump(skipped, "not_messages_post")
            continue
        if not sid:
            rep._bump(skipped, "no_session_header")
            continue
        try:
            obj = json.loads(raw)
            if not isinstance(obj.get("messages"), list):
                raise ValueError
        except (ValueError, AttributeError):
            rep._bump(skipped, "body_without_messages")
            continue
        sessions.setdefault(sid, []).append({
            "order": (meta.get("received_at_ms", 0), meta.get("exchange_id", 0), path.name),
            "path": req_path, "headers": pairs, "body": raw,
            "agent": lower.get("x-claude-code-agent-id")})
    first = {sid: min(t["order"] for t in turns) for sid, turns in sessions.items()}
    ordered = []
    for sid in sorted(sessions, key=lambda s: first[s]):
        for turn in sorted(sessions[sid], key=lambda t: t["order"]):
            ordered.append(dict(turn, session_id=sid))
    return ordered, skipped


def replay_headers(pairs, session_id):
    out = []
    for name, value in pairs:
        lower = name.lower()
        if lower in DROPPED_HEADERS:
            continue
        if lower in ("authorization", "x-api-key"):
            value = "Bearer private-replay-not-a-key" if lower == "authorization" else "private-replay-not-a-key"
        elif lower == "x-ck-instance" and (value == REDACTED or not TOKEN_CHARSET.fullmatch(value)):
            value = "replay-" + rep.digest(session_id.encode())[:24]
        out.append((name, value))
    return out


# ---------------------------------------------------------------------------
# Fake upstream


class UpstreamServer(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), FakeAnthropic)
        self.records, self.lock = [], threading.Lock()


class FakeAnthropic(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        body = b"ok"
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        server = cast(UpstreamServer, self.server)
        length = int(self.headers.get("content-length") or 0)
        body = self.rfile.read(length)
        with server.lock:
            server.records.append(body)
        usage = max(1, len(body) // 4)
        message = {"id": "msg_private_replay", "type": "message", "role": "assistant",
                   "model": "claude-replay", "content": [], "stop_reason": None, "stop_sequence": None,
                   "usage": {"input_tokens": usage, "output_tokens": 1,
                             "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}
        events = [("message_start", {"type": "message_start", "message": message}),
                  ("content_block_start", {"type": "content_block_start", "index": 0,
                                           "content_block": {"type": "text", "text": ""}}),
                  ("content_block_delta", {"type": "content_block_delta", "index": 0,
                                           "delta": {"type": "text_delta", "text": "OK"}}),
                  ("content_block_stop", {"type": "content_block_stop", "index": 0}),
                  ("message_delta", {"type": "message_delta",
                                     "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                                     "usage": {"output_tokens": 2}}),
                  ("message_stop", {"type": "message_stop"})]
        sse = "".join("event: %s\ndata: %s\n\n" % (n, json.dumps(d)) for n, d in events).encode()
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("request-id", "req-private-legacy-replay")
        self.send_header("content-length", str(len(sse)))
        self.end_headers()
        self.wfile.write(sse)
        self.wfile.flush()


# ---------------------------------------------------------------------------
# Private stack


def copy_binary(source: Path, bin_dir: Path, name: str):
    """A private `ckdev-*` copy, the probe-side equivalent of ckdev_binary: the
    fleet's process-name rules reserve `ck-*`, and a launched file under target/
    could be rebuilt underneath a run."""
    destination = bin_dir / name
    shutil.copyfile(source, destination)
    destination.chmod(0o700)
    source_sha, copy_sha = rep.digest(source.read_bytes()), rep.digest(destination.read_bytes())
    if source_sha != copy_sha:
        raise RuntimeError("copy of %s does not match its source" % name)
    return destination, {"sha256": copy_sha, "bytes": destination.stat().st_size}


def stage_store(source: Path, destination: Path):
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % destination, uri=True)
    try:
        version = conn.execute("PRAGMA user_version").fetchone()[0]
    finally:
        conn.close()
    return {"sha256": rep.digest(destination.read_bytes()), "bytes": destination.stat().st_size,
            "sqlite_user_version": version}


def private_env(private: Path):
    env = {k: v for k, v in os.environ.items() if not k.startswith(SCRUBBED_ENV_PREFIXES)}
    env.update({"HOME": str(private / "home"), "XDG_CONFIG_HOME": str(private / "config"),
                "XDG_RUNTIME_DIR": str(private / "runtime"), "XDG_DATA_HOME": str(private / "data"),
                "XDG_CACHE_HOME": str(private / "cache"), "XDG_STATE_HOME": str(private / "xdg-state"),
                "SUBC_PORT": "0", "TMPDIR": str(private / "tmp")})
    return env


def subc_config(private: Path, upstream_port: int, context_limit_tokens=None):
    gateway_env = {"AIPROXY_LISTEN": "127.0.0.1:0",
                   "AIPROXY_UPSTREAM_HTTP": "127.0.0.1:%d" % upstream_port,
                   "AIPROXY_CAPTURE_DIR": str(private / "gateway-captures"),
                   "AIPROXY_STATE_DIR": str(private / "state"),
                   "AIPROXY_TRANSFORM_TARGET": "magic-context"}
    if context_limit_tokens is not None:
        gateway_env["AIPROXY_CONTEXT_LIMIT_TOKENS"] = str(context_limit_tokens)
    return {"version": 1,
            "storage": {"backend": "sqlite", "data_home": str(private / "data")},
            "modules": {
                "thalamus": {"program": str(private / "bin/ckdev-thalamus"), "reserved": True,
                             "args": [], "env": gateway_env},
                "magic-context": {"program": str(private / "bin/ckdev-mc"), "reserved": True, "args": [],
                                  "env": {"MAGIC_CONTEXT_STORAGE_DIR":
                                          str(private / "data/cortexkit/magic-context")}}}}


class Stack:
    def __init__(self, args, mc: Path, context_fixture, label):
        self.args, self.mc, self.fixture, self.label = args, mc, context_fixture, label
        self.private = Path(tempfile.mkdtemp(prefix="cc-legacy-replay-"))
        self.daemon = None
        self.upstream = None
        self.stragglers = None
        self.connection = self.private / "runtime/subc-connection.json"

    def __enter__(self):
        try:
            self.start()
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *exc):
        self.stop()

    def start(self):
        p = self.private
        os.chmod(p, 0o700)
        for name in ("config/cortexkit", "runtime", "data", "state", "bin", "home", "project", "tmp", "cache"):
            (p / name).mkdir(parents=True, exist_ok=True)
        self.inputs = {}
        _, self.inputs["daemon"] = copy_binary(self.args.daemon, p / "bin", "ckdev-subc")
        _, self.inputs["mc"] = copy_binary(self.mc, p / "bin", "ckdev-mc")
        _, self.inputs["gateway"] = copy_binary(self.args.gateway, p / "bin", "ckdev-thalamus")
        self.query, _ = copy_binary(self.args.query, p / "bin", "ckdev-subc-query")
        expected = self.args.expect_sha256.get(self.label)
        if expected and expected != self.inputs["mc"]["sha256"]:
            raise RuntimeError("%s MC copy sha256 %s does not match the expected %s"
                               % (self.label, self.inputs["mc"]["sha256"], expected))
        store = p / "data/cortexkit/magic-context/context.db"
        self.inputs["context_store"] = stage_store(self.fixture, store) if self.fixture else "fresh"
        self.upstream = UpstreamServer()
        threading.Thread(target=self.upstream.serve_forever, daemon=True).start()
        upstream_port = self.upstream.server_address[1]
        check_port("fake upstream", upstream_port)
        config = subc_config(p, upstream_port, self.args.context_limit_tokens)
        (p / "config/cortexkit/subc.jsonc").write_text(json.dumps(config, indent=2))
        self.env = private_env(p)
        self.daemon_log = open(p / "daemon.log", "wb")
        self.daemon = subprocess.Popen([str(p / "bin/ckdev-subc")], env=self.env, cwd=str(p / "project"),
                                       stdout=self.daemon_log, stderr=self.daemon_log, start_new_session=True)
        deadline = time.monotonic() + 60
        while not self.connection.exists():
            if self.daemon.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError("private daemon did not publish its connection file")
            time.sleep(0.05)
        for endpoint in json.loads(self.connection.read_text()).get("endpoints", []):
            check_port("private daemon", int(endpoint.get("port", 0)))
        self.startup_status = self.wait_ready()
        bound = (self.startup_status or {}).get("bound_addr") or ""
        if not bound.startswith("127.0.0.1:"):
            raise RuntimeError("gateway reported no loopback listener")
        check_port("private gateway", int(bound.rsplit(":", 1)[1]))
        self.gateway_addr = bound

    def status(self):
        """proxy.status via the production checkout's subc-query, or None."""
        try:
            out = subprocess.run([str(self.query), str(self.connection), "management", "thalamus",
                                  '{"method":"proxy.status"}'], capture_output=True, timeout=30,
                                 cwd=str(self.private / "project"), env=self.env)
        except (OSError, subprocess.SubprocessError):
            return None
        if out.returncode != 0:
            return None
        try:
            return json.loads(out.stdout)
        except ValueError:
            return None

    def wait_ready(self):
        """Wait until the gateway has bound, installed the transform and answered its
        attach-time epoch check, or the startup budget runs out. A gateway that never
        gets there is still replayed, because a gateway that refuses every turn is
        exactly what the report must show."""
        deadline = time.monotonic() + self.args.startup_timeout
        status = None
        daemon = cast(subprocess.Popen, self.daemon)
        while time.monotonic() < deadline:
            if daemon.poll() is not None:
                raise RuntimeError("private daemon exited during startup")
            status = self.status() or status
            if status and status.get("bound_addr") and status.get("transform_installed") and \
                    (status.get("attach_epoch_check") or {}).get("status"):
                return status
            time.sleep(0.25)
        log("%s: startup budget ran out before the transform was ready; replaying anyway" % self.label)
        return status

    def decision_rows(self):
        texts = [path.read_text(errors="replace")
                 for path in sorted((self.private / "state/decisions").glob("decisions-*.jsonl*"))]
        return rep.parse_decision_rows("\n".join(texts))

    def gateway_capture_shas(self):
        captures = self.private / "gateway-captures"
        return {int(path.name.split("-", 1)[0]): rep.digest(path.read_bytes())
                for path in captures.glob("*-req-body")}

    def stop(self):
        if self.daemon is not None:
            # Only this run's own daemon child, through the handle that reserves its pid. Its
            # process group is not signalled: the modules the daemon started were never
            # created here, and none of them was recorded when it started.
            if self.daemon.poll() is None:
                try:
                    self.daemon.terminate()
                    self.daemon.wait(timeout=15)
                except (ProcessLookupError, subprocess.TimeoutExpired):
                    self.daemon.kill()
                    try:
                        self.daemon.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        log("%s: the private daemon survived SIGKILL" % self.label)
            self.stragglers = find_stragglers(self.private)
            if self.stragglers:
                log("%s: REPORTED %d private process(es) still running (not killed: their "
                    "creation was never recorded); see the paths in the report"
                    % (self.label, len(self.stragglers)))
            self.daemon_log.close()
        if self.upstream is not None:
            self.upstream.shutdown()
            self.upstream.server_close()
        if self.args.keep_private:
            log("%s: private directory kept at %s (contains replayed content; delete it)"
                % (self.label, self.private))
        else:
            shutil.rmtree(self.private, ignore_errors=True)


def check_port(what, port):
    if port in FORBIDDEN_PORTS:
        raise RuntimeError("%s bound port %d, which belongs to the live stack" % (what, port))


def find_stragglers(private: Path):
    """Processes whose command line mentions this run's private bin directory.

    That is an observation, not ownership: a name in an argument is a string any program
    may carry, the executable's real path is never read, and no start time is recorded. So
    each match is reported with the evidence that could be gathered and left running; the
    caller decides what to do. Returns an empty list for a clean shutdown, or None when the
    lookup itself is unavailable.
    """
    marker = str(private / "bin") + "/"
    try:
        found = subprocess.run(["pgrep", "-f", marker], capture_output=True, text=True).stdout.split()
    except OSError:
        log("pgrep unavailable; cannot check for leftover private processes")
        return None
    evidence = []
    for value in found:
        if not value.isdigit():
            continue
        pid = int(value)
        if pid <= 1 or pid == os.getpid():
            continue
        evidence.append({"pid": pid, "command_mentions": marker,
                         "reason": "not signalled: no recorded creation identity and no executable check"})
    return evidence


# ---------------------------------------------------------------------------
# One arm


def send(addr, path, headers, body):
    host, port = addr.rsplit(":", 1)
    client = http.client.HTTPConnection(host, int(port), timeout=120)
    try:
        client.putrequest("POST", path, skip_host=True, skip_accept_encoding=True)
        client.putheader("Host", "api.anthropic.com")
        for name, value in headers:
            client.putheader(name, value)
        client.putheader("Content-Length", str(len(body)))
        client.endheaders(body)
        response = client.getresponse()
        return response.status, response.read()
    finally:
        client.close()


def run_arm(args, captures, mc: Path, fixture, label):
    log("%s: starting private stack" % label)
    with Stack(args, mc, fixture, label) as stack:
        turns = []
        upstream = cast(UpstreamServer, stack.upstream)
        for index, capture in enumerate(captures):
            with upstream.lock:
                before = len(upstream.records)
            status, response = send(stack.gateway_addr, capture["path"],
                                    replay_headers(capture["headers"], capture["session_id"]), capture["body"])
            with upstream.lock:
                forwarded = upstream.records[before:]
            turns.append(observe_turn(index, capture, status, response, forwarded))
        final_status = stack.status()
        # The decision log is written off the request path; give the writer a moment
        # to drain before reading, and stop as soon as every turn has its row.
        rows, malformed = stack.decision_rows()
        deadline = time.monotonic() + 5
        while len(rows) < len(turns) and time.monotonic() < deadline:
            time.sleep(0.2)
            rows, malformed = stack.decision_rows()
        capture_shas = stack.gateway_capture_shas()
        inputs = dict(stack.inputs)
    join_mismatches = sum(1 for t in turns if capture_shas.get(t["index"]) != rep.digest(captures[t["index"]]["body"]))
    inputs.update({"captures_sha256": rep.digest("\n".join(rep.digest(c["body"]) for c in captures).encode()),
                   "captures": len(captures),
                   "gateway_sha256": inputs["gateway"]["sha256"], "daemon_sha256": inputs["daemon"]["sha256"],
                   "context_limit_tokens": args.context_limit_tokens,
                   "exchange_join_mismatches": join_mismatches})
    inputs["teardown_stragglers_reported"] = stack.stragglers
    report = rep.build_report(turns, final_status, stack.startup_status, rows, malformed, inputs)
    if join_mismatches:
        report["health"].append("decision_rows_not_joinable")
    rep.assert_content_free(report, [c["body"] for c in captures])
    return report


def observe_turn(index, capture, status, response, forwarded):
    source = capture["body"]
    turn = {"index": index, "session": rep.short(capture["session_id"].encode()),
            "agent": rep.short(capture["agent"].encode()) if capture.get("agent") else None,
            "status": status, "source_sha": rep.short(source),
            "source_messages": len(json.loads(source)["messages"]),
            "source_view": rep.prefix_view(source),
            "forwarded": bool(forwarded), "forwarded_count": len(forwarded)}
    if not forwarded:
        turn["error_type"] = rep.safe_error_type(response)
        return turn
    # A provider-rejected rewrite is re-sent once; the last body is what was served.
    body = forwarded[-1]
    turn.update({"forwarded_sha": rep.short(body), "identical": body == source,
                 "forwarded_messages": len(json.loads(body).get("messages") or []),
                 "forwarded_view": rep.prefix_view(body),
                 "forwarded_fields": rep.field_checksums(body),
                 "forwarded_system_blocks": rep.system_blocks(body, source),
                 "validator": None if body == source else rep.validate_outbound(body),
                 "signed": rep.signed_fidelity(rep.signed_blocks(rep.parse_spans(source)),
                                               rep.signed_blocks(rep.parse_spans(body)))})
    return turn


# ---------------------------------------------------------------------------
# CLI


def summary(report, label):
    t, s = report["turns"], report["signed_thinking"]
    p = report["prefix_stability"]["totals"]
    return ("%s: sent %d, gateway observed %s, rewritten %d, raw %d, refused %d; validator %d/%d; "
            "ctx_reduce armed %s unauthorized %s; epoch %s; MC codes %s; signed %d forwarded %d mismatched; "
            "prefix %d stable %d explained %d unexplained; health %s"
            % (label, t["sent"], t["observed_by_gateway"], t["rewritten"], t["passed_raw"], t["refused"],
               report["outbound_validator"]["gateway_fenced"], report["outbound_validator"]["probe_failures"],
               report["ctx_reduce"]["armed"], report["ctx_reduce"]["unauthorized"],
               report["mc"]["epoch_check_final"], report["mc"]["error_codes"] or "none",
               s["forwarded"], s["mismatches"], p["stable"], p["shrinks_explained"], p["shrinks_unexplained"],
               ",".join(report["health"]) or "clean"))


def write_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    def stack_args(p):
        p.add_argument("--captures", type=Path, required=True,
                       help="directory of NNN-req-body / NNN-req-meta.json captures (read-only)")
        p.add_argument("--daemon", type=Path, required=True, help="ck-subc built from the pinned subconscious rev")
        p.add_argument("--gateway", type=Path, required=True, help="production ck-thalamus (release build)")
        p.add_argument("--query", type=Path, required=True,
                       help="subc-query example built from the same production checkout")
        p.add_argument("--startup-timeout", type=float, default=90.0)
        p.add_argument("--context-limit-tokens", type=int, default=None,
                       help="AIPROXY_CONTEXT_LIMIT_TOKENS for the gateway; default: the gateway's own")
        p.add_argument("--keep-private", action="store_true",
                       help="keep the private run directory for debugging (it holds replayed content)")
        p.add_argument("--output-dir", type=Path, required=True)

    run = sub.add_parser("run", help="replay through one MC binary")
    stack_args(run)
    run.add_argument("--mc", type=Path, required=True)
    run.add_argument("--context-fixture", type=Path, default=None,
                     help="context.db fixture to copy for MC; omit for a fresh store")
    run.add_argument("--mc-sha256", default=None, help="refuse unless the MC copy has this sha256")

    compare = sub.add_parser("compare", help="replay through a baseline and a candidate MC, then diff")
    stack_args(compare)
    compare.add_argument("--baseline", type=Path, required=True)
    compare.add_argument("--candidate", type=Path, required=True)
    compare.add_argument("--baseline-sha256", default=None)
    compare.add_argument("--candidate-sha256", default=None)
    compare.add_argument("--context-fixture", type=Path, default=None,
                         help="fixture for both arms unless an arm-specific one is given")
    compare.add_argument("--baseline-context-fixture", default=None,
                         help="path, or 'fresh' for a store the baseline MC initialises")
    compare.add_argument("--candidate-context-fixture", default=None, help="path, or 'fresh'")

    diff = sub.add_parser("diff", help="diff two existing reports")
    diff.add_argument("baseline", type=Path)
    diff.add_argument("candidate", type=Path)
    diff.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)
    if args.command == "run":
        args.expect_sha256 = {"run": args.mc_sha256}
    elif args.command == "compare":
        args.expect_sha256 = {"baseline": args.baseline_sha256, "candidate": args.candidate_sha256}
    return args


def arm_fixture(specific, shared):
    if specific == "fresh":
        return None
    if specific:
        return Path(specific)
    return shared


def main(argv=None):
    args = parse_args(argv)
    if args.command == "diff":
        result = rep.diff_reports(json.loads(args.baseline.read_text()), json.loads(args.candidate.read_text()))
        if args.output:
            write_json(args.output, result)
        print(json.dumps({k: result[k] for k in ("verdict", "comparable", "regressions", "new_problems")}))
        return 1 if result["verdict"] == "regression" else 0
    os.umask(0o077)
    captures, skipped = load_captures(args.captures)
    if not captures:
        raise SystemExit("no replayable Messages API captures under the given directory")
    log("%d turns in %d sessions; skipped %s" % (len(captures), len({c["session_id"] for c in captures}),
                                                 skipped or "none"))
    if args.command == "run":
        report = run_arm(args, captures, args.mc, args.context_fixture, "run")
        report["inputs"]["skipped_captures"] = skipped
        write_json(args.output_dir / "report.json", report)
        print(summary(report, "run"))
        return 0
    reports = {}
    for label, mc, fixture in (("baseline", args.baseline, arm_fixture(args.baseline_context_fixture, args.context_fixture)),
                               ("candidate", args.candidate, arm_fixture(args.candidate_context_fixture, args.context_fixture))):
        reports[label] = run_arm(args, captures, mc, fixture, label)
        reports[label]["inputs"]["skipped_captures"] = skipped
        write_json(args.output_dir / (label + ".json"), reports[label])
        print(summary(reports[label], label))
    result = rep.diff_reports(reports["baseline"], reports["candidate"])
    write_json(args.output_dir / "diff.json", result)
    print("diff: verdict %s; regressions %s; new problems %s; turns changing outcome %d; "
          "turns forwarding different bytes %d"
          % (result["verdict"], result["regressions"] or "none", result["new_problems"] or "none",
             len(result["turn_outcome_changes"]), result["turns_with_different_forwarded_bytes"]))
    return 1 if result["verdict"] == "regression" else 0


if __name__ == "__main__":
    sys.exit(main())
