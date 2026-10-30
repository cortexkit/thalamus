#!/usr/bin/env python3
"""Record Pi 1.3.0/1.4.0 using only a loopback provider and a disposable HOME.

Run on Linux with network access:
    python3 probes/pi/make_head_fixtures.py

npm installs and raw sessions live under target/scratch, never the operator's Pi
home. Only sanitized Pi-written entries and provenance are copied to fixtures.
"""
import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional

from mock_provider import Mock
from probe import Rpc

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
VERSIONS = ("1.3.0", "1.4.0")
PACKAGE_SHA256 = {
    "1.3.0": "ae2785e870b81a8c8e1d44510a57b5ee0bfc9e974679ac2faaada4aabee3d3c0",
    "1.4.0": "d155c16ef6fa00960fbf58b2911536e80b05f33700e0b14fbd08967ede0c7428",
}
DESTINATIONS = (
    REPO / "crates/thalamus-harness-module/src/runner/fixtures/pi",
    REPO / "pi-extension/thalamus/test/fixtures/head",
)


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def environment(home, tmp):
    return {
        "PATH": os.environ["PATH"], "HOME": str(home), "TMPDIR": str(tmp),
        "LANG": "C.UTF-8", "PI_OFFLINE": "1", "PI_SKIP_VERSION_CHECK": "1",
        "PI_TELEMETRY": "0", "npm_config_update_notifier": "false",
    }


def install(version, root):
    home = root / "npm-home"
    home.mkdir()
    env = environment(home, root)
    package = "@earendil-works/pi-coding-agent@" + version
    packed = subprocess.check_output(
        ["npm", "pack", package, "--json", "--pack-destination", str(root)], env=env, cwd=root,
    )
    metadata = json.loads(packed)[0]
    tarball = root / metadata["filename"]
    digest = hashlib.sha256(tarball.read_bytes()).hexdigest()
    require(digest == PACKAGE_SHA256[version], f"Unexpected npm tarball checksum for Pi {version}: {digest}")
    prefix = root / "install"
    subprocess.run(
        ["npm", "install", "--prefix", str(prefix), str(tarball), "--ignore-scripts", "--no-audit", "--no-fund"],
        env=env, cwd=root, check=True,
    )
    binary = prefix / "node_modules/.bin/pi"
    actual = subprocess.check_output([str(binary), "--version"], env=env, cwd=root, text=True).strip()
    require(actual == version, f"Expected Pi {version}, got {actual!r}")
    return binary, {
        "package": package, "tarball": metadata["filename"], "integrity": metadata["integrity"],
        "sha256": digest,
    }


def record(binary, root, port):
    for name in ("home", "agent", "sessions", "work"):
        (root / name).mkdir()
    agent = root / "agent"
    (agent / "models.json").write_text(json.dumps({"providers": {"probe": {
        "baseUrl": f"http://127.0.0.1:{port}/v1", "api": "openai-completions", "apiKey": "fixture-key",
        "models": [{"id": name, "name": name, "contextWindow": 32768, "maxTokens": 1024,
                    "input": ["text", "image"], "reasoning": True} for name in ("probe", "probe-alternate")],
    }}}))
    (agent / "settings.json").write_text(json.dumps({
        "defaultProvider": "probe", "defaultModel": "probe", "cacheWarming": "off",
        "compaction": {"enabled": False}, "retry": {"enabled": False},
    }))
    env = environment(root / "home", root)
    env["PI_CODING_AGENT_DIR"] = str(agent)
    args = [str(binary), "--mode", "rpc", "--session-dir", str(root / "sessions"),
            "--no-extensions", "--extension", str(HERE / "head_fixture_extension.mjs"),
            "--no-skills", "--no-prompt-templates", "--no-context-files", "--no-mcp", "--no-approve",
            "--offline", "--provider", "probe", "--model", "probe", "--system-prompt", "Fixture system prompt."]
    with (root / "stderr.log").open("wb") as stderr:
        process = subprocess.Popen(args, cwd=root / "work", env=env, stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=stderr)
        assert process.stdin is not None
        rpc = Rpc(process, "fixtures")

        def send(command) -> dict:
            response = rpc.send(command, timeout=30)
            require(response.get("success"), f"RPC failed: {response}")
            data = response.get("data")
            return data if isinstance(data, dict) else {}

        def turn(message, **extra):
            mark = rpc.mark()
            send({"type": "prompt", "message": message, **extra})
            _, settled = rpc.wait_settled(mark, timeout=30)
            require(settled is not None, f"Pi did not settle after {message}")
            errors = [event for _, event in rpc.events[mark:] if event.get("type") == "extension_error"]
            require(not errors, f"Extension errors: {errors}")

        try:
            send({"type": "get_state"})
            turn("STRING_USER")
            send({"type": "set_model", "provider": "probe", "modelId": "probe-alternate"})
            # RPC's images option makes Pi persist a genuine array user message.
            turn("HEAD_FIXTURE array user", images=[{
                "type": "image", "mimeType": "image/png",
                "data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC",
            }])
            send({"type": "prompt", "message": "/fixture-custom"})
            send({"type": "bash", "command": "printf FIXTURE_BASH"})
            # RPC's flag is the non-interactive equivalent of Pi's !! prefix.
            send({"type": "bash", "command": "printf FIXTURE_EXCLUDED", "excludeFromContext": True})
            turn("BASH_CONTEXT_USER")
            with Mock.lock:
                bash_context = json.dumps(Mock.requests[-1]["body"])
            require("FIXTURE_BASH" in bash_context, "Normal ! output missing from provider request")
            require("Fixture custom message." in bash_context, "Custom message missing from provider request")
            require("FIXTURE_EXCLUDED" not in bash_context, "!! output leaked to the provider")
            send({"type": "prompt", "message": "/fixture-branch"})
            turn("BRANCH_USER")
            send({"type": "prompt", "message": "/fixture-cut"})
            turn("CUT_USER")
            turn("AFTER_CUT_USER")
            send({"type": "prompt", "message": "/fixture-label"})
            state = send({"type": "get_state"})
            entries = send({"type": "get_entries"})
            raw = Path(state["sessionFile"]).read_text()
            records = [json.loads(line) for line in raw.splitlines()]
            # The journal, not get_messages' projected context, is the fixture authority.
            require(records[1:] == entries["entries"], "RPC entries differ from the Pi-written journal")
            with Mock.lock:
                last_request = Mock.requests[-1]["body"]
            require("Fixture compaction summary." in json.dumps(last_request), "Draft summary not projected")
            require("STRING_USER" not in json.dumps(last_request), "Compaction retained the discarded prefix")
            require("Fixture edited assistant text." in json.dumps(last_request), "Context edit not projected")
            leaf_before_switch = entries["leafId"]
            send({"type": "prompt", "message": "/fixture-branch"})
            switched = send({"type": "get_entries"})
            require(switched["entries"] == entries["entries"], "Branch switch unexpectedly appended entries")
            require(switched["leafId"] != leaf_before_switch, "Branch switch did not move the in-memory leaf")
            send({"type": "switch_session", "sessionPath": state["sessionFile"]})
            reloaded = send({"type": "get_entries"})
            require(reloaded["entries"] == entries["entries"], "Reload unexpectedly appended entries")
            require(reloaded["leafId"] == records[-1]["id"], "Reload did not select the last non-session entry")
            require(records[-1]["type"] == "label", "Final entry is not a label")
            return records, reloaded["leafId"], {
                "leaf_before_switch": leaf_before_switch,
                "leaf_after_unpersisted_switch": switched["leafId"],
                "leaf_after_reload": reloaded["leafId"],
                "reload_appended_entries": False,
            }
        finally:
            process.stdin.close()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait(timeout=10)


def sanitize(records, leaf, observations):
    ids = {entry["id"]: f"entry-{index:03d}" for index, entry in enumerate(records[1:], 1)}
    ids[records[0]["id"]] = "00000000-0000-4000-8000-000000000001"
    cwd = records[0]["cwd"]
    timestamp_index = 0

    def clean(value: Any, key: Optional[str] = None) -> Any:
        nonlocal timestamp_index
        if key == "timestamp":
            if isinstance(value, str):
                result = f"2026-01-01T00:00:{timestamp_index:02d}.000Z"
                timestamp_index += 1
                return result
            return 1767225600000
        if key == "durationMs":
            return 1
        if isinstance(value, dict):
            return {k: clean(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [clean(v) for v in value]
        if isinstance(value, str):
            return ids.get(value, value.replace(cwd, "/fixture/work")
                           .replace(str(Path(cwd).parent), "/fixture")
                           .replace(str(REPO), "/fixture/repo"))
        return value

    return clean(records), ids[leaf], clean(observations)


def validate(records, leaf):
    entries = records[1:]
    kinds = {entry["type"] for entry in entries}
    require({"message", "model_change", "context_edit", "compaction", "custom_message"} <= kinds,
            f"Missing entry kinds: {kinds}")
    messages = [entry["message"] for entry in entries if entry["type"] == "message"]
    require(any(m["role"] == "user" and isinstance(m["content"], str) for m in messages), "No string user")
    require(any(m["role"] == "user" and isinstance(m["content"], list) for m in messages), "No array user")
    assistant_parts = {part["type"] for m in messages if m["role"] == "assistant" for part in m["content"]}
    require({"text", "thinking", "toolCall"} <= assistant_parts, f"Missing assistant parts: {assistant_parts}")
    require(any(m["role"] == "toolResult" and m.get("details") and
                any(p["type"] == "image" for p in m["content"]) for m in messages), "No image result with details")
    require(any(m["role"] == "bashExecution" and m["output"] == "FIXTURE_BASH" for m in messages), "No ! bash result")
    require(any(m["role"] == "bashExecution" and m["output"] == "FIXTURE_EXCLUDED" and
                m.get("excludeFromContext") is True for m in messages), "No !! bash result")
    cuts = [entry for entry in entries if entry["type"] == "compaction"]
    require(len(cuts) == 1 and cuts[0].get("fromHook") is True, f"Not a turn_end compaction: {cuts}")
    require(cuts[0]["details"]["cortexkit"]["cut_id"] == "fixture-cut", "Lost cut metadata")
    parents = [entry["parentId"] for entry in entries]
    require(any(parents.count(parent) > 1 for parent in parents if parent), "No branch")
    require(any(entry["id"] == leaf for entry in entries), "Missing leaf")
    raw = json.dumps(records)
    require("target/scratch" not in raw and str(Path.home()) not in raw, "Unsanitized fixture path")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, default=REPO / "target/scratch")
    args = parser.parse_args()
    args.scratch.mkdir(parents=True, exist_ok=True)
    provenance = {}
    for version in VERSIONS:
        with tempfile.TemporaryDirectory(prefix="pi-head-fixtures-", dir=args.scratch.resolve()) as temp:
            root = Path(temp)
            binary, package = install(version, root)
            with Mock.lock:
                Mock.requests.clear()
            server = ThreadingHTTPServer(("127.0.0.1", 0), Mock)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                records, leaf, observations = record(binary, root, server.server_port)
            finally:
                server.shutdown()
                server.server_close()
            records, leaf, observations = sanitize(records, leaf, observations)
            validate(records, leaf)
            data = "".join(json.dumps(entry, separators=(",", ":"), ensure_ascii=False) + "\n" for entry in records)
            provenance[version] = dict(package, leafId=leaf, entries=len(records) - 1,
                                       fixture_sha256=hashlib.sha256(data.encode()).hexdigest(),
                                       leaf_observations=observations)
            for destination in DESTINATIONS:
                destination.mkdir(parents=True, exist_ok=True)
                (destination / f"pi-{version}.jsonl").write_text(data)
            print(f"PI_FIXTURE_OK {version} {len(records) - 1} entries", flush=True)
    for destination in DESTINATIONS:
        (destination / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")


if __name__ == "__main__":
    main()
