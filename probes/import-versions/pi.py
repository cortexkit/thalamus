"""Record real Pi journals and compare a byte-for-byte copy on Pi 1.8.0."""

import json
import re
import shutil
import subprocess
import sys
import time
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from importlib import import_module
from pathlib import Path
from threading import Thread

from common import PI, PI_OLD, PNG, REPO, child, encoded, environment, registry, tarball


CURRENT = "1.8.0"
IMAGE = {"type": "image", "mimeType": "image/png", "data": PNG}
NEXT = "IMPORT_NEXT"


def fixtures():
    sys.path.insert(0, str(REPO / "probes/pi"))
    try:
        return import_module("mock_provider").Mock, import_module("probe").Rpc
    finally:
        sys.path.pop(0)


def install(version, prefix, cache):
    env = environment(prefix / "home")
    env.update(npm_config_cache=str(cache / "npm"), npm_config_update_notifier="false")
    path = prefix / "node_modules/.bin/pi"
    if not path.exists():
        package = PI_OLD if tuple(map(int, version.split("."))) < (0, 74, 0) else PI
        deps = registry(package, version).get("dependencies", {})
        # A floating Pi dependency can remove exports expected by the old CLI.
        # Use the floors the release declared for its own Pi libraries.
        overrides = {name: spec.lstrip("^~") for name, spec in deps.items()
                     if re.fullmatch(r"@(mariozechner|earendil-works)/pi-[\w-]+", name)
                     and re.fullmatch(r"[~^]?\d+\.\d+\.\d+", spec)}
        (prefix / "package.json").write_bytes(encoded({"private": True, "overrides": overrides}))
        archive = prefix / "pi.tgz"
        print(f"Pi {version} archive SHA-256: {tarball(package, version, archive)}", file=sys.stderr)
        subprocess.run(["npm", "install", "--prefix", prefix, str(archive), "--ignore-scripts", "--no-audit", "--no-fund"],
                       env=env, stdout=sys.stderr, check=True, timeout=160)
        archive.unlink()
    process = subprocess.run([path, "--version"], env=env, cwd=prefix, timeout=20, capture_output=True, text=True)
    actual = process.stdout.strip() or process.stderr.strip()
    if process.returncode or actual != version:
        raise RuntimeError(f"Pi --version exit {process.returncode}: {process.stdout.strip()!r}; {process.stderr.strip()[:500]}")
    return path


@contextmanager
def model(Mock):
    with ThreadingHTTPServer(("127.0.0.1", 0), Mock) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def rpc_host(binary, root, work, port, Rpc, session=None):
    env = environment(root / "home")
    agent = root / "home/.pi/agent"
    agent.mkdir(parents=True)
    sessions = root / "sessions"
    sessions.mkdir()
    (agent / "models.json").write_bytes(encoded({"providers": {"probe": {
        "baseUrl": f"http://127.0.0.1:{port}/v1", "api": "openai-completions", "apiKey": "fixture-key",
        "models": [{"id": "probe", "name": "probe", "contextWindow": 32768, "maxTokens": 1024,
                    "input": ["text", "image"], "reasoning": True,
                    "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0}}],
    }}}))
    (agent / "settings.json").write_bytes(encoded({
        "defaultProvider": "probe", "defaultModel": "probe", "defaultThinkingLevel": "medium",
        "cacheWarming": "off", "compaction": {"enabled": False, "keepRecentTokens": 30},
        "retry": {"enabled": False},
    }))
    env.update(PI_CODING_AGENT_DIR=str(agent), PI_OFFLINE="1", PI_SKIP_VERSION_CHECK="1", PI_TELEMETRY="0",
               PI_DISABLE_VERSION_CHECK="1", SHELL="/bin/sh")
    args = [binary, "--mode", "rpc", "--session-dir", sessions, "--provider", "probe", "--model", "probe",
            "--system-prompt", "Import probe system prompt."]
    if session:
        args += ["--session", session]
    else:
        args += ["--extension", Path(__file__).with_name("pi_branch.mjs")]
    log = root / "stderr.log"
    with child(args, log, cwd=work, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            yield Rpc(proc, root.name)
        except (BrokenPipeError, EOFError) as e:
            raise RuntimeError(f"{e}; Pi stderr: {log.read_text()[-2200:]}") from e


def command(rpc, kind, timeout=12, **params):
    reply = rpc.send({"type": kind, **params}, timeout=timeout)
    if not reply.get("success"):
        raise RuntimeError(f"{kind}: {reply.get('error', reply)}")
    return reply.get("data", {})


def turn(rpc, message, **params):
    mark = rpc.mark()
    command(rpc, "prompt", message=message, **params)
    _, event = rpc.wait_event(lambda e: e.get("type") in ("agent_settled", "agent_end", "__eof__"), mark, timeout=12)
    if event is None or event[1]["type"] == "__eof__":
        raise TimeoutError(f"no settled event after {message!r}")
    until = time.monotonic() + 6
    while True:
        state = command(rpc, "get_state")
        if not (state.get("isStreaming") or state.get("isCompacting") or state.get("isProcessing")):
            break
        if time.monotonic() >= until:
            raise TimeoutError(f"Pi did not return to idle after {message!r}")
        time.sleep(0.06)
    for _, step in rpc.events[mark:]:
        if step.get("type") == "extension_error":
            raise RuntimeError(step.get("error", "Pi extension error"))


def optional(rpc, kind):
    try:
        return command(rpc, kind)
    except (RuntimeError, TimeoutError) as e:
        return {"error": str(e)}


def record(binary, root, work, port, Rpc):
    notes = {}
    with rpc_host(binary, root, work, port, Rpc) as rpc:
        command(rpc, "get_state")
        turn(rpc, "IMPORT_PLAIN " + "prefix " * 24)
        turn(rpc, "IMPORT_ABANDONED")
        try:
            command(rpc, "prompt", message="/import-probe-branch")
        except RuntimeError as e:
            notes["branch"] = str(e)
        turn(rpc, "IMPORT_BRANCHED " + "prefix " * 24)
        session = Path(command(rpc, "get_state")["sessionFile"])
        if not coverage(read_records(session.read_bytes()))["branch"]:
            try:
                # The oldest RPC calls this operation branch, and writes the
                # continuation to a new journal linked to the original.
                candidates = command(rpc, "get_branch_messages", timeout=3)["messages"]
                target = next(item["entryId"] for item in candidates if "IMPORT_ABANDONED" in item["text"])
                command(rpc, "branch", timeout=5, entryId=target)
                turn(rpc, "IMPORT_BRANCHED " + "prefix " * 24)
            except (RuntimeError, TimeoutError, KeyError, StopIteration) as e:
                notes["branch"] = str(e) or type(e).__name__
        turn(rpc, "IMPORT_BEFORE_COMPACT " + "prefix " * 24)
        try:
            command(rpc, "compact", timeout=20)
        except (RuntimeError, TimeoutError) as e:
            notes["compaction"] = str(e)
        turn(rpc, "IMPORT_THINK THINK_USAGE")
        turn(rpc, "IMPORT_RICH TOOL_TURN", images=[IMAGE])
        state = command(rpc, "get_state")
        return Path(state["sessionFile"]), notes


def shape(records):
    fields = set()

    def walk(value, path):
        if isinstance(value, dict):
            discriminator = value.get("role") or value.get("type")
            if discriminator:
                path += f"<{discriminator}>"
            for k, child_value in value.items():
                walk(child_value, f"{path}.{k}")
        elif isinstance(value, list):
            for child_value in value:
                walk(child_value, path + "[]")
        else:
            fields.add(f"{path}:{type(value).__name__}")

    for row in records:
        walk(row, "")
    return fields


def coverage(records):
    entries = records[1:]
    messages = [row["message"] for row in entries if row["type"] == "message"]
    parts = {p.get("type") for m in messages if isinstance(m.get("content"), list)
             for p in m["content"] if isinstance(p, dict)}
    parents = [row.get("parentId") for row in entries if row.get("parentId")]
    return {
        "text": any(m.get("role") == "user" and "IMPORT_PLAIN" in json.dumps(m) for m in messages)
        and any(m.get("role") == "assistant" and "PROBE_DONE" in json.dumps(m) for m in messages),
        "tool": "toolCall" in parts and any(m.get("role") == "toolResult" and "PROBE_TOOL" in json.dumps(m)
                                             for m in messages),
        "thinking": "thinking" in parts,
        "image": "image" in parts,
        "compaction": any(row["type"] == "compaction" for row in entries),
        "branch": bool(records[0].get("parentSession")) or len(set(parents)) < len(parents),
    }


def read_records(raw):
    return [json.loads(line) for line in raw.split(b"\n") if line]


def conversation(context):
    """Keep the persisted conversation; the release generates its own system prompt."""
    result = []
    for row in context:
        if row["role"] in ("system", "developer"):
            continue
        content = row.get("content")
        # Older OpenAI-compatible clients send a single text block as an array.
        if (isinstance(content, list) and len(content) == 1 and isinstance(content[0], dict)
                and content[0].keys() == {"type", "text"} and content[0]["type"] == "text"):
            row = {**row, "content": content[0]["text"]}
        result.append(row)
    return result


def read_copy(binary, root, work, port, Rpc, Mock, original, raw, read_entries):
    root.mkdir()
    session = root / original.name
    shutil.copyfile(original, session)
    if session.read_bytes() != raw:
        raise RuntimeError("initial copy differs from the original journal")
    with rpc_host(binary, root, work, port, Rpc, session) as rpc:
        state = command(rpc, "get_state")
        if Path(state["sessionFile"]).resolve() != session:
            raise RuntimeError(f"Pi opened {state['sessionFile']!r}, not the copied journal")
        messages = optional(rpc, "get_messages")
        entries = optional(rpc, "get_entries") if read_entries else {}
        after_open = session.read_bytes()
        (root / "after-open.jsonl").write_bytes(after_open)
        with Mock.lock:
            start = len(Mock.requests)
        turn(rpc, NEXT)
        with Mock.lock:
            requests = [item["body"]["messages"] for item in Mock.requests[start:]]
        if not requests or NEXT not in json.dumps(requests[0]):
            raise RuntimeError("next turn did not reach the stand-in model")
        after_turn = session.read_bytes()
    return {
        "loaded": True, "open_rewrote": after_open != raw, "after_open_header": read_records(after_open)[0].get("version"),
        "turn_preserved_prefix": after_turn.startswith(raw), "messages": messages, "entries": entries,
        "next_context": requests[0], "state": state,
    }


def run(version, root, cache):
    Mock, Rpc = fixtures()
    old = install(version, root / "install", cache)
    current = old if version == CURRENT else install(CURRENT, cache / f"pi-{CURRENT}", cache)
    work = root / "work"
    work.mkdir()
    with model(Mock) as port:
        journal, notes = record(old, root / "record", work, port, Rpc)
        raw = journal.read_bytes()
        records = read_records(raw)
        result = {"source": version, "header": records[0].get("version"), "coverage": coverage(records),
                  "capture_errors": notes, "record_count": len(records) - 1}
        control, control_notes = record(current, root / "record-1.8.0", work, port, Rpc)
        control_records = read_records(control.read_bytes())
        old_fields, new_fields = shape(records), shape(control_records)
        result.update(shape_matches=old_fields == new_fields, source_fields=sorted(old_fields - new_fields),
                      control_fields=sorted(new_fields - old_fields), control_coverage=coverage(control_records),
                      control_errors=control_notes)
        readings = {}
        for label, bin_path in (("source", old), ("target", current)):
            try:
                readings[label] = read_copy(bin_path, root / (label + "-read"), work, port, Rpc, Mock, journal, raw,
                                           read_entries=label == "target")
            except (OSError, RuntimeError) as e:
                readings[label] = {"loaded": False, "error": str(e)}
        (root / "readings.json").write_bytes(encoded(readings))
        source, target = readings["source"], readings["target"]
        result.update(loaded=target["loaded"], source_read_error=source.get("error"), target_read_error=target.get("error"))
        if not source["loaded"] or not target["loaded"]:
            result["outcome"] = "not finished" if target["loaded"] else "load/next-turn failed"
            return result
        result.update({k: target[k] for k in ("open_rewrote", "after_open_header", "turn_preserved_prefix")})
        result.update(messages_match=source["messages"] == target["messages"],
                      next_context_matches=source["next_context"] == target["next_context"],
                      next_messages_match=conversation(source["next_context"]) == conversation(target["next_context"]),
                      state_count_matches=source["state"].get("messageCount") == target["state"].get("messageCount"),
                      entries_match=target["entries"].get("entries") == records[1:])
        preserved = (
            result["header"] == 3 and not result["open_rewrote"] and result["turn_preserved_prefix"]
            and result["entries_match"] and result["messages_match"] and result["next_messages_match"]
            and all(result["coverage"].values())
        )
        result["outcome"] = ("pass" if result["next_context_matches"] else "same chat, request differs") if preserved else "differs"
        return result
