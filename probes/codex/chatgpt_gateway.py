#!/usr/bin/env python3
"""What Codex 0.144.0 itself puts on the wire when it is launched the way the Thalamus
harness launches it (a sealed private home and a plain-HTTP custom provider), so a
gateway in front of it can attach ChatGPT subscription credentials.

Two questions, both answered against a synthetic loopback provider only:

1. Which headers does Codex send by itself in custom-provider mode (originator,
   User-Agent, session-id, anything account-like), and which body fields does it send?
2. Which compaction path does it take (local summary request on `/responses`, or the
   remote protocol), under which trigger, and what does that request look like?

The sealed config is read from the harness crate's own source
(`crates/thalamus-harness-codex/src/config.rs` and `protocol.rs`), so a change there
shows up here instead of being silently re-typed. Variants change one named thing each
and record the exact config/env difference.

Usage:
  python3 probes/codex/chatgpt_gateway.py run --output probes/codex/scratch/gw-run
  python3 probes/codex/chatgpt_gateway.py analyze probes/codex/scratch/gw-run \
      --json OUT.json --markdown OUT.md

`analyze` scrubs ports, private paths, the operator's user/home/host names and the OS
version, then checks the measured facts. It exits nonzero when a fact no longer holds,
so rerunning it after a Codex upgrade flags drift instead of re-describing it.
"""
import argparse
import getpass
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
from typing import Optional

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent.parent
sys.path.insert(0, str(ROOT))
# The fake provider, process-group owner and JSON-RPC client are defined and documented
# in `probe.py` (the app-server control-surface probe); reuse them rather than copy them.
from probe import Processes, Provider, Rpc, client_id, completed, dump  # noqa: E402

CONFIG_RS = REPO / "crates/thalamus-harness-codex/src/config.rs"
PROTOCOL_RS = REPO / "crates/thalamus-harness-codex/src/protocol.rs"
PRIVATE_DIRS = ["home", "codex", "workspace", "xdg-config", "xdg-data", "tmp"]
# A harmless builtin: it only records a plan in the host, so a forced call runs nothing.
PLAN_TOOL = ("update_plan", {"plan": [{"step": "synthetic step", "status": "completed"}]})
SYNTHETIC_INSTANCE = "synthetic-instance-token-not-a-credential"
INSTANCE_ENV = "THALAMUS_CK_INSTANCE"


def harness_launch():
    """The sealed launch exactly as the harness crate writes it."""
    source = CONFIG_RS.read_text()
    template = re.search(r'let text = format!\(\s*r#"(.*?)"#', source, re.S)
    token_env = re.search(r'pub const TOKEN_ENV: &str = "([^"]+)";', source)
    dummy = re.search(r'pub const DUMMY_TOKEN: &str = "([^"]+)";', source)
    client = re.search(r'"clientInfo":\{"name":"([^"]+)","version":"([^"]+)"\}', PROTOCOL_RS.read_text())
    if not (template and token_env and dummy and client):
        raise RuntimeError("harness sealed-launch source moved; update the extraction")
    return {"template": template.group(1), "token_env": token_env.group(1), "dummy": dummy.group(1),
            "client_name": client.group(1), "client_version": client.group(2)}


def sealed_root(base, name, launch, provider_url, config_edit=None):
    """Mirror `SealedConfig::create`: owner-only directories, owner-only config file."""
    root = base / name
    root.mkdir(mode=0o700)
    os.chmod(root, 0o700)
    for d in PRIVATE_DIRS:
        (root / d).mkdir(mode=0o700)
        os.chmod(root / d, 0o700)
    text = launch["template"].replace("{provider_url}", provider_url).replace("{TOKEN_ENV}", launch["token_env"])
    sealed_text = text
    if config_edit:
        text = config_edit(text)
    config = root / "codex" / "config.toml"
    config.write_text(text)
    os.chmod(config, 0o600)
    env = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "HOME": str(root / "home"),
           "CODEX_HOME": str(root / "codex"), "XDG_CONFIG_HOME": str(root / "xdg-config"),
           "XDG_DATA_HOME": str(root / "xdg-data"), "TMPDIR": str(root / "tmp"),
           launch["token_env"]: launch["dummy"], "NO_PROXY": "127.0.0.1,localhost"}
    return root, env, text, sealed_text


def config_diff(sealed, actual):
    before, after = sealed.splitlines(), actual.splitlines()
    return {"removed": [l for l in before if l not in after], "added": [l for l in after if l not in before]}


def rename_provider(name):
    return lambda text: text.replace('name = "Thalamus configured Responses endpoint"', f'name = "{name}"')


def add_provider_line(line):
    return lambda text: text.rstrip("\n") + "\n" + line + "\n"


def add_top_line(line):
    return lambda text: line + "\n" + text


def chain(*edits):
    def apply(text):
        for edit in edits:
            text = edit(text)
        return text
    return apply


# name -> (config edit, extra env, clientInfo override, what it isolates)
SCENARIOS = {
    "sealed": (None, {}, None, "Exact harness sealed launch (`SealedConfig`) and harness clientInfo."),
    "client-codex-cli": (None, {}, "codex_cli_rs",
                         "Only clientInfo.name changed to codex_cli_rs."),
    "env-originator": (None, {"CODEX_INTERNAL_ORIGINATOR_OVERRIDE": "codex_cli_rs"}, None,
                       "Only CODEX_INTERNAL_ORIGINATOR_OVERRIDE=codex_cli_rs added to the environment."),
    "instance-header": (add_provider_line(f'env_http_headers = {{ "x-ck-instance" = "{INSTANCE_ENV}" }}'),
                        {INSTANCE_ENV: SYNTHETIC_INSTANCE}, None,
                        "Provider env_http_headers carries a launch token from the environment."),
    "auto-compact-local": (add_top_line("model_auto_compact_token_limit = 1000"), {}, None,
                           "Custom provider name; low auto-compact limit to force pre-turn and mid-turn triggers."),
    "remote-v2": (chain(rename_provider("OpenAI"), add_top_line("model_auto_compact_token_limit = 1000")), {}, None,
                  "Provider display name OpenAI (remote compaction identity); low auto-compact limit."),
    "refusals": (None, {}, None,
                 "Exact sealed launch; the provider answers with error statuses a gateway could return."),
}

# Error answers, in order, for the refusals scenario: the ChatGPT backend's usage-limit
# body (shape from Broca's production captures), the gateway's existing credential
# refusal body, a 401, and an ordinary throttle.
REFUSALS = [
    ("usage_limit", {"status": 429, "error_body": {"error": {
        "type": "usage_limit_reached", "message": "The usage limit has been reached",
        "plan_type": "pro", "resets_at": 4102444800, "resets_in_seconds": 3600}}}),
    ("gateway_503", {"status": 503, "error_body": {"type": "error", "error": {
        "type": "overloaded_error",
        "message": "This turn was not sent. Retry later. (upstream_credential_unavailable)"}}}),
    ("unauthorized", {"status": 401, "error_body": {"error": {
        "type": "invalid_request_error", "code": "invalid_api_key", "message": "synthetic 401"}}}),
    ("throttle", {"status": 429, "headers": {"retry-after": "1"}, "error_body": {"error": {
        "type": "rate_limit_exceeded", "message": "synthetic throttle"}}}),
]


class LabelledProvider(Provider):
    """The `probe.py` fake provider, also tagging each captured request with the running scenario."""
    scenario: Optional[str] = None

    def record(self, handler, raw):
        entry = {"scenario": self.scenario, "method": handler.command, "path": handler.path,
                 "header_pairs": [[k, v] for k, v in handler.headers.items()],
                 "raw": raw.decode()}
        self.requests.append(entry)
        with (self.out / "http.jsonl").open("a") as f:
            f.write(json.dumps(entry) + "\n")


def turn(rpc, tid, text):
    return rpc.call("turn/start", {"threadId": tid, "clientUserMessageId": client_id(tid, text),
                                  "input": [{"type": "text", "text": text}]})


def run(args):
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise RuntimeError("Choose an empty output directory to keep captures unambiguous")
    # Codex reports the git checkout around its cwd (remote URL, commit, dirty flag) in
    # request metadata, so where the private roots live is itself a measured input.
    roots = Path(args.private_base).resolve() / out.name if args.private_base else out / "private"
    roots.mkdir(mode=0o700, parents=True)
    launch = harness_launch()
    processes = Processes()
    provider = LabelledProvider(out)
    summary = {"python": sys.version, "codex": args.codex, "launch_source": {
        "config_rs": str(CONFIG_RS.relative_to(REPO)), "protocol_rs": str(PROTOCOL_RS.relative_to(REPO)),
        "client_info": [launch["client_name"], launch["client_version"]], "token_env": launch["token_env"]},
        "scenarios": {}, "output": str(out), "private_roots": str(roots),
        "private_roots_inside_git_checkout": subprocess.run(
            ["/usr/bin/git", "-C", str(roots), "rev-parse", "--show-toplevel"],
            capture_output=True).returncode == 0}
    files = []
    selected = list(SCENARIOS) if args.scenario == "all" else [args.scenario]
    if "9999" in provider.url:
        raise RuntimeError("port 9999 is reserved for the operator; rerun")
    try:
        for name in selected:
            edit, extra_env, client_name, purpose = SCENARIOS[name]
            provider.scenario = name
            root, env, text, sealed_text = sealed_root(roots, name, launch, provider.url, edit)
            env = {**env, **extra_env}
            record = {"purpose": purpose, "config_diff_from_sealed": config_diff(sealed_text, text),
                      "extra_env": sorted(extra_env), "client_name": client_name or launch["client_name"],
                      "events": {}}
            summary["scenarios"][name] = record
            if name == selected[0]:
                version = subprocess.run([args.codex, "--version"], env=env, cwd=root / "workspace",
                                         capture_output=True, text=True, timeout=15, check=True)
                summary["version"] = version.stdout.strip()
            err = (out / (name + ".stderr")).open("w")
            files.append(err)
            # The argv the harness's `Host::launch` uses (crates/thalamus-harness-codex/src/host.rs):
            # strict config, stdio app-server, workspace as the working directory.
            proc = processes.spawn([args.codex, "--strict-config", "app-server", "--listen", "stdio://"],
                                   env, root / "workspace", err)
            rpc = Rpc(proc, out, name)
            init = rpc.call("initialize", {"clientInfo": {"name": record["client_name"],
                                                          "version": launch["client_version"]},
                                           "capabilities": {"experimentalApi": True}})
            rpc.send({"method": "initialized"})
            record["events"]["initialize"] = init
            start = rpc.call("thread/start", {"cwd": str(root / "workspace"), "model": "gpt-5.4",
                                              "modelProvider": "thalamus",
                                              "baseInstructions": "Private offline harness session.",
                                              "approvalPolicy": "never", "sandbox": "read-only"})
            if "error" in start:
                raise RuntimeError(start)
            tid = start["result"]["thread"]["id"]
            record["thread_id"] = tid
            ev = record["events"]
            if name in ("sealed", "instance-header"):
                provider.plan(text="first", reasoning=True)
                turn(rpc, tid, f"{name.upper()}_FIRST")
                ev["first_end"] = completed(rpc, tid)
                provider.plan(tool=PLAN_TOOL)
                provider.plan(text="after-tool")
                turn(rpc, tid, f"{name.upper()}_TOOL")
                ev["tool_end"] = completed(rpc, tid)
                provider.plan(text="SYNTHETIC_MANUAL_SUMMARY")
                ev["manual_compact"] = rpc.call("thread/compact/start", {"threadId": tid})
                ev["manual_compact_end"] = completed(rpc, tid)
                provider.plan(text="after-compact")
                turn(rpc, tid, f"{name.upper()}_AFTER_COMPACT")
                ev["after_compact_end"] = completed(rpc, tid)
            elif name in ("client-codex-cli", "env-originator"):
                provider.plan(text="identity")
                turn(rpc, tid, f"{name.upper()}_FIRST")
                ev["first_end"] = completed(rpc, tid)
            elif name == "refusals":
                for label, plan in REFUSALS:
                    before = len(provider.requests)
                    provider.plan(**plan)
                    turn(rpc, tid, f"REFUSAL_{label.upper()}")
                    ev[label + "_end"] = completed(rpc, tid)
                    ev[label + "_requests"] = len(provider.requests) - before
                provider.plan(text="after-refusals")
                turn(rpc, tid, "REFUSAL_RECOVERED")
                ev["recovered_end"] = completed(rpc, tid)
            elif name in ("auto-compact-local", "remote-v2"):
                remote = name == "remote-v2"
                summary_plan = {"compaction": True} if remote else {"text": "SYNTHETIC_AUTO_SUMMARY"}
                # Pre-turn: the first reply reports usage above the limit, so the next user
                # turn compacts before it samples.
                provider.plan(text="high-usage", tokens=2000)
                turn(rpc, tid, "PRE_TURN_FIRST")
                ev["pre_first_end"] = completed(rpc, tid)
                provider.plan(**summary_plan)
                provider.plan(text="after-pre-turn")
                turn(rpc, tid, "PRE_TURN_SECOND")
                ev["pre_second_end"] = completed(rpc, tid)
                # Mid-turn: a tool call reports usage above the limit, so the follow-up
                # sample inside the same turn is preceded by a compaction.
                provider.plan(tool=PLAN_TOOL, tokens=2000)
                provider.plan(**summary_plan)
                provider.plan(text="after-mid-turn")
                turn(rpc, tid, "MID_TURN_USER")
                ev["mid_end"] = completed(rpc, tid)
                # A manual compaction too, so all three triggers are seen under this provider name.
                provider.plan(**summary_plan)
                ev["manual_compact"] = rpc.call("thread/compact/start", {"threadId": tid})
                ev["manual_compact_end"] = completed(rpc, tid)
                provider.plan(text="after-manual")
                turn(rpc, tid, "AFTER_MANUAL")
                ev["after_manual_end"] = completed(rpc, tid)
            # Drain leftover plans so a scenario that sent fewer requests than planned
            # cannot hand its replies to the next scenario.
            leftovers = []
            while not provider.plans.empty():
                leftovers.append(provider.plans.get_nowait())
            record["unconsumed_plans"] = leftovers
            processes.stop(proc)
    finally:
        provider.release.set()
        processes.close()
        provider.close()
        for f in files:
            f.close()
        remaining = []
        for proc in processes.children:
            try:
                os.killpg(proc.pid, 0)
                remaining.append(proc.pid)
            except ProcessLookupError:
                pass
            except PermissionError:
                remaining.append(proc.pid)
        summary["cleanup"] = {"child_pids": [p.pid for p in processes.children],
                              "all_children_reaped": all(p.poll() is not None for p in processes.children),
                              "remaining_process_groups": remaining}
        summary["http_request_count"] = len(provider.requests)
        dump(out / "summary.json", summary)
        print(json.dumps({"version": summary.get("version"), "scenarios": list(summary["scenarios"]),
                          "http_requests": len(provider.requests), "cleanup": summary["cleanup"]}, indent=2))
        if remaining:
            raise RuntimeError("owned process groups survived cleanup")


# Body fields Broca's ChatGPT family can emit (`openai_responses_chatgpt.rs` `shape`, built
# on `openai_responses.rs` `build_request_body`): store forced false; max_output_tokens,
# temperature and top_p removed; service_tier only when a tier is requested.
BROCA_CHATGPT_FIELDS = {"model", "stream", "input", "instructions", "reasoning", "include", "tools",
                        "tool_choice", "store", "prompt_cache_key", "service_tier"}
BROCA_REMOVED_FIELDS = {"max_output_tokens", "temperature", "top_p"}
COMPACTION_PROMPT = "You are performing a CONTEXT CHECKPOINT COMPACTION."


class Scrubber:
    """Replace machine, user and run identity with stable placeholders."""

    def __init__(self, summary, capture):
        literal = {}
        for path in {summary.get("private_roots"), summary.get("output"), str(capture.resolve())}:
            if path:
                literal[path] = "<private-roots>" if path == summary.get("private_roots") else "<capture>"
                literal[os.path.realpath(path)] = literal[path]
        literal[str(REPO)] = "<checkout>"
        literal[os.path.realpath(str(REPO))] = "<checkout>"
        literal[str(Path.home())] = "<home>"
        # Longest first, so a path is replaced before any prefix of it.
        self.literal = sorted(literal.items(), key=lambda kv: -len(kv[0]))
        self.words = [(w, tag) for w, tag in ((getpass.getuser(), "<user>"), (socket.gethostname(), "<host>"),
                                             (socket.gethostname().split(".")[0], "<host>")) if len(w) > 2]
        self.uuids = {}

    def __call__(self, text):
        for value, tag in self.literal:
            text = text.replace(value, tag)
        for value, tag in self.words:
            text = re.sub(re.escape(value), tag, text)
        text = re.sub(r"127\.0\.0\.1:\d+", "127.0.0.1:<port>", text)
        text = re.sub(r"\((Mac OS|macOS|Linux|Windows)[^;()]*;", r"(\1 <os-version>;", text)
        text = re.sub(r"https://[^\s\"\\]+\.git", "<git-remote-url>", text)
        text = re.sub(r"\b[0-9a-f]{40}\b", "<git-commit>", text)
        text = re.sub(r"\b(turn_started_at_unix_ms\\?\"?:)\d+", r"\1<ms>", text)
        text = re.sub(r"<timezone>[^<]*</timezone>", "<timezone><tz></timezone>", text)

        def label(match):
            value = match.group(0)
            return self.uuids.setdefault(value, f"<uuid-{len(self.uuids) + 1}>")
        return re.sub(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", label, text)


def load(capture):
    summary = json.loads((capture / "summary.json").read_text())
    http = [json.loads(line) for line in (capture / "http.jsonl").read_text().splitlines()]
    for i, entry in enumerate(http, 1):
        entry["line"] = i
        entry["body"] = json.loads(entry["raw"]) if entry["raw"] else {}
        entry["h"] = {}
        for k, v in entry["header_pairs"]:
            entry["h"].setdefault(k.lower(), []).append(v)
        meta = entry["h"].get("x-codex-turn-metadata", ["{}"])[0]
        entry["meta"] = json.loads(meta)
        users = [part.get("text", "") for item in entry["body"].get("input", []) if item.get("role") == "user"
                 for part in item.get("content", []) if isinstance(part, dict)]
        entry["last_user"] = users[-1] if users else ""
    return summary, http


def one(entry, name):
    values = entry["h"].get(name, [])
    return values[0] if len(values) == 1 else values


def analyze(args):
    capture = args.capture.resolve()
    summary, http = load(capture)
    scrub = Scrubber(summary, capture)
    by = {}
    for e in http:
        by.setdefault(e["scenario"], []).append(e)
    launch = summary["launch_source"]
    dummy = harness_launch()["dummy"]
    checks = []

    def check(name, ok, observed):
        checks.append({"check": name, "pass": bool(ok), "observed": json.loads(scrub(json.dumps(observed)))})

    turns = [e for e in http if e["meta"].get("request_kind") == "turn"]
    compactions = [e for e in http if e["meta"].get("request_kind") == "compaction"]
    check("version is codex-cli 0.144.0", summary.get("version") == "codex-cli 0.144.0", summary.get("version"))
    check("cleanup left no owned process group", not summary["cleanup"]["remaining_process_groups"]
          and summary["cleanup"]["all_children_reaped"], summary["cleanup"]["remaining_process_groups"])
    check("every request is POST /v1/responses (no GET, no /responses/compact, no upgrade)",
          all(e["method"] == "POST" and e["path"] == "/v1/responses" and "upgrade" not in e["h"] for e in http),
          sorted({(e["method"], e["path"]) for e in http}))
    check("every request is a turn or a compaction by x-codex-turn-metadata.request_kind",
          len(turns) + len(compactions) == len(http), sorted({e["meta"].get("request_kind") for e in http}))
    sealed = by.get("sealed", [])
    expected_names = ["x-codex-beta-features", "x-codex-window-id", "x-codex-turn-metadata", "x-client-request-id",
                      "session-id", "thread-id", "accept", "content-type", "authorization", "originator",
                      "user-agent", "host", "content-length"]
    check("sealed launch sends exactly the measured header names, in order",
          sealed and all([k.lower() for k, _ in e["header_pairs"]] == expected_names for e in sealed),
          sorted({tuple(k.lower() for k, _ in e["header_pairs"]) for e in sealed}))
    name, version = launch["client_info"]
    for scenario, origin, prefix, suffix in [
            ("sealed", name, name, name), ("client-codex-cli", "codex_cli_rs", "codex_cli_rs", "codex_cli_rs"),
            ("env-originator", "codex_cli_rs", "codex_cli_rs", name)]:
        rows = by.get(scenario, [])
        ok = rows and all(one(e, "originator") == origin and one(e, "user-agent").startswith(prefix + "/0.144.0 (")
                          and one(e, "user-agent").endswith(f"({suffix}; {version})") for e in rows)
        check(f"{scenario}: originator {origin}, User-Agent {prefix}/0.144.0 (...) ({suffix}; {version})", ok,
              sorted({(one(e, "originator"), one(e, "user-agent")) for e in rows}))
    accountish = sorted({k for e in http for k in e["h"] if any(
        w in k for w in ("account", "chatgpt", "openai", "organization", "fedramp", "cookie"))})
    check("no account-like header (account/chatgpt/openai/organization/fedramp/cookie) is ever sent",
          not accountish, accountish)
    check("authorization is exactly one 'Bearer <harness dummy>' and x-api-key is absent",
          all(e["h"].get("authorization") == ["Bearer " + dummy] and "x-api-key" not in e["h"] for e in http),
          sorted({str(e["h"].get("authorization")) for e in http}))
    ids_ok = all(one(e, "session-id") == one(e, "thread-id") == one(e, "x-client-request-id")
                 == summary["scenarios"][e["scenario"]]["thread_id"] == e["body"].get("prompt_cache_key")
                 == e["meta"].get("session_id") and len(one(e, "session-id")) <= 64 for e in http)
    check("session-id == thread-id == x-client-request-id == prompt_cache_key == thread id, <= 64 chars",
          ids_ok, sorted({len(one(e, "session-id")) for e in http}))
    check("x-codex-beta-features is remote_compaction_v2 on every request, whatever the provider name",
          all(one(e, "x-codex-beta-features") == "remote_compaction_v2" for e in http),
          sorted({str(one(e, "x-codex-beta-features")) for e in http}))
    inst = by.get("instance-header", [])
    check("env_http_headers x-ck-instance rides every request of its scenario, turns and compaction alike",
          inst and all(e["h"].get("x-ck-instance") == [SYNTHETIC_INSTANCE] for e in inst)
          and any(e["meta"].get("request_kind") == "compaction" for e in inst)
          and not any("x-ck-instance" in e["h"] for e in http if e["scenario"] != "instance-header"),
          [(e["meta"].get("request_kind"), "x-ck-instance" in e["h"]) for e in inst])
    keys = sorted({tuple(e["body"]) for e in http})
    expected_keys = ("model", "instructions", "input", "tools", "tool_choice", "parallel_tool_calls", "reasoning",
                     "store", "stream", "include", "prompt_cache_key", "text", "client_metadata")
    check("every body has exactly the measured top-level fields, in order", keys == [expected_keys], keys)
    check("store false, stream true, include reasoning.encrypted_content on every request",
          all(e["body"]["store"] is False and e["body"]["stream"] is True
              and e["body"]["include"] == ["reasoning.encrypted_content"] for e in http), None)
    check("no field Broca's ChatGPT family strips or that would chain server state",
          not any(set(e["body"]) & (BROCA_REMOVED_FIELDS | {"previous_response_id", "conversation"}) for e in http),
          None)
    check("no input item_reference (history is self-contained)",
          not any(i.get("type") == "item_reference" for e in http for i in e["body"]["input"]), None)
    outside = not summary.get("private_roots_inside_git_checkout")
    # `workspaces` in x-codex-turn-metadata names the git checkout around Codex's cwd (path,
    # remote URL, commit, dirty flag). Codex fills it from a background git lookup per turn
    # (codex-rs/core/src/turn_metadata.rs), so inside a checkout it appears only on requests
    # sent after that lookup finished; outside one, never.
    with_ws = [e["line"] for e in http if "workspaces" in e["meta"]]
    check("workspaces git metadata (remote URL, commit, dirty flag) appears only when the cwd is inside a git "
          "checkout, on a timing-dependent subset of requests",
          (not with_ws) if outside else bool(with_ws),
          {"private_roots_inside_git_checkout": not outside, "lines_with_workspaces": with_ws})
    check("client_metadata repeats the turn-metadata JSON and ids in the body",
          all(e["body"]["client_metadata"].get("x-codex-turn-metadata") == one(e, "x-codex-turn-metadata")
              for e in http), None)

    def comp(scenario):
        return [e for e in by.get(scenario, []) if e["meta"].get("request_kind") == "compaction"]
    local = comp("sealed") + comp("instance-header") + comp("auto-compact-local")
    check("custom provider name: every compaction is a local summary request on /v1/responses",
          local and all(e["meta"]["compaction"]["implementation"] == "responses" and e["body"]["tools"] == []
                        and e["body"]["parallel_tool_calls"] is False
                        and e["last_user"].startswith(COMPACTION_PROMPT) for e in local),
          sorted({(e["meta"]["compaction"]["trigger"], e["meta"]["compaction"]["phase"]) for e in local}))
    phases = sorted({(e["meta"]["compaction"]["trigger"], e["meta"]["compaction"]["reason"],
                      e["meta"]["compaction"]["phase"]) for e in comp("auto-compact-local")})
    check("local triggers: auto pre_turn and auto mid_turn on context_limit, manual standalone_turn",
          phases == [("auto", "context_limit", "mid_turn"), ("auto", "context_limit", "pre_turn"),
                     ("manual", "user_requested", "standalone_turn")], phases)
    remote = comp("remote-v2")
    check("provider name OpenAI: every compaction is remote v2 on /v1/responses ending in compaction_trigger",
          remote and all(e["meta"]["compaction"]["implementation"] == "responses_compaction_v2"
                         and e["body"]["input"][-1] == {"type": "compaction_trigger"} and e["body"]["tools"]
                         and not e["last_user"].startswith(COMPACTION_PROMPT) for e in remote),
          sorted({(e["meta"]["compaction"]["trigger"], e["meta"]["compaction"]["phase"]) for e in remote}))
    windows = [(e["meta"]["request_kind"], e["meta"]["window_id"].rsplit(":", 1)[1]) for e in sealed]
    check("window id suffix advances by one after a compaction",
          windows == [("turn", "0")] * 3 + [("compaction", "0"), ("turn", "1")], windows)
    ev = summary["scenarios"].get("refusals", {}).get("events", {})
    outcome = {label: (ev.get(label + "_end", {}).get("params", {}).get("turn", {}).get("error") or {}).get(
        "codexErrorInfo") for label, _ in REFUSALS}
    check("refusals: usage-limit 429 -> usageLimitExceeded; 503 and 401 -> other; throttle -> too many attempts",
          outcome == {"usage_limit": "usageLimitExceeded", "gateway_503": "other", "unauthorized": "other",
                      "throttle": {"responseTooManyFailedAttempts": {"httpStatusCode": 429}}}, outcome)
    check("refusals: one request each (no client retry), and the thread still completes a turn afterwards",
          all(ev.get(label + "_requests") == 1 for label, _ in REFUSALS)
          and ev.get("recovered_end", {}).get("params", {}).get("turn", {}).get("status") == "completed",
          {label: ev.get(label + "_requests") for label, _ in REFUSALS})

    rows = []
    for e in http:
        rows.append(json.loads(scrub(json.dumps({
            "line": e["line"], "scenario": e["scenario"], "method": e["method"], "path": e["path"],
            "header_pairs": e["header_pairs"], "turn_metadata": e["meta"], "body_fields": list(e["body"]),
            "input_items": [[i.get("type"), i.get("role")] for i in e["body"].get("input", [])],
            "tools": [[t.get("type"), t.get("name")] for t in e["body"].get("tools", [])],
            "scalars": {k: v for k, v in e["body"].items() if k not in ("input", "tools", "client_metadata")},
            "last_user_prefix": e["last_user"][:120], "raw": e["raw"]}))))
    refusal_errors = {label: ev.get(label + "_end", {}).get("params", {}).get("turn", {}).get("error")
                      for label, _ in REFUSALS}
    report = {"version": summary.get("version"), "source_tag": "rust-v0.144.0",
              "launch_source": launch, "private_roots_inside_git_checkout": not outside,
              "scenarios": {k: {"purpose": v["purpose"], "config_diff_from_sealed": v["config_diff_from_sealed"],
                                "extra_env": v["extra_env"], "client_name": v["client_name"]}
                            for k, v in summary["scenarios"].items()},
              "broca_comparison": {
                  "codex_fields_broca_does_not_emit": sorted(set(expected_keys) - BROCA_CHATGPT_FIELDS),
                  "broca_fields_codex_did_not_send": sorted(BROCA_CHATGPT_FIELDS - set(expected_keys))},
              "refusal_errors": json.loads(scrub(json.dumps(refusal_errors))),
              "checks": checks, "requests": rows}
    report = json.loads(scrub(json.dumps(report)))
    if args.json:
        args.json.write_text(json.dumps(report, indent=1) + "\n")
    if args.markdown:
        args.markdown.write_text(markdown(report))
    failed = [c["check"] for c in checks if not c["pass"]]
    print(f"python {sys.version.split()[0]}; {len(checks)} checks, {len(checks) - len(failed)} passed, "
          f"{len(http)} requests")
    for name in failed:
        print("FAILED:", name)
    return 1 if failed else 0


def markdown(report):
    out = [f"# Codex {report['version']} in custom-provider mode: scrubbed capture\n",
           f"Private roots inside a git checkout: {report['private_roots_inside_git_checkout']}.\n",
           "## Checks\n", "| Check | Pass | Observed |", "|---|---|---|"]
    for c in report["checks"]:
        observed = json.dumps(c["observed"])
        out.append(f"| {c['check']} | {'yes' if c['pass'] else '**NO**'} | `{observed[:300]}` |")
    out += ["", "## Scenarios\n", "| Scenario | Purpose | Config added | Extra env | clientInfo.name |",
            "|---|---|---|---|---|"]
    for name, s in report["scenarios"].items():
        added = "; ".join(s["config_diff_from_sealed"]["added"]) or "-"
        out.append(f"| {name} | {s['purpose']} | `{added}` | {', '.join(s['extra_env']) or '-'} | {s['client_name']} |")
    out += ["", "## First request of each scenario: headers in wire order\n"]
    seen = set()
    for r in report["requests"]:
        if r["scenario"] in seen:
            continue
        seen.add(r["scenario"])
        out += [f"### {r['scenario']} (line {r['line']})\n", "| Header | Value |", "|---|---|"]
        for k, v in r["header_pairs"]:
            out.append(f"| `{k}` | `{v[:400]}` |")
        out.append("")
    out += ["## Every request\n", "| Line | Scenario | Kind | Compaction (trigger/phase/implementation) | Window | "
            "Input item types | Tools | parallel_tool_calls | Last user text |", "|---|---|---|---|---|---|---|---|---|"]
    for r in report["requests"]:
        m = r["turn_metadata"]
        c = m.get("compaction")
        comp = f"{c['trigger']}/{c['phase']}/{c['implementation']}" if c else "-"
        items = ", ".join(t if not role else f"{t}:{role}" for t, role in r["input_items"])
        out.append(f"| {r['line']} | {r['scenario']} | {m.get('request_kind')} | {comp} | "
                   f"{m.get('window_id', '').rsplit(':', 1)[-1]} | {items} | {len(r['tools'])} | "
                   f"{r['scalars'].get('parallel_tool_calls')} | {r['last_user_prefix'][:60]!r} |")
    first = report["requests"][0]
    out += ["", "## Body field inventory (first sealed request)\n", "| Field | Value or shape |", "|---|---|"]
    body = json.loads(first["raw"])
    for k, v in body.items():
        if k == "input":
            shown = "array: " + ", ".join(f"{t}:{role}" if role else t for t, role in first["input_items"])
        elif k == "tools":
            shown = "array: " + ", ".join(f"{t}:{n}" if n else t for t, n in first["tools"])
        elif k == "client_metadata":
            shown = "object keys: " + ", ".join(v)
        else:
            shown = json.dumps(v)[:200]
        out.append(f"| `{k}` | `{shown}` |")
    b = report["broca_comparison"]
    out += ["", "Fields Codex sends that Broca's ChatGPT family never emits: "
            + ", ".join(f"`{k}`" for k in b["codex_fields_broca_does_not_emit"]) + ".",
            "Broca fields Codex did not send: " + ", ".join(f"`{k}`" for k in b["broca_fields_codex_did_not_send"])
            + " (Broca sends `service_tier` only when a tier is requested).", "",
            "## Error answers as Codex reports them\n", "| Answer | turn.error |", "|---|---|"]
    for label, err in report["refusal_errors"].items():
        out.append(f"| {label} | `{json.dumps(err)[:400]}` |")
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    run_p = sub.add_parser("run", help="launch Codex against the fake provider and capture")
    run_p.add_argument("--codex", default=str(Path.home() / ".local/bin/codex"))
    run_p.add_argument("--output", default=str(ROOT / "scratch" / time.strftime("gw-%Y%m%d-%H%M%S")))
    run_p.add_argument("--scenario", choices=["all", *SCENARIOS], default="all")
    run_p.add_argument("--private-base", help="create the sealed roots here instead of under --output")
    an_p = sub.add_parser("analyze", help="scrub a capture and check the measured facts")
    an_p.add_argument("capture", type=Path)
    an_p.add_argument("--json", type=Path)
    an_p.add_argument("--markdown", type=Path)
    args = parser.parse_args()
    if args.command == "run":
        args.codex = str(Path(args.codex).resolve())
        import signal
        for signum in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signum, lambda *_: sys.exit(130))
        run(args)
    else:
        sys.exit(analyze(args))


if __name__ == "__main__":
    main()
