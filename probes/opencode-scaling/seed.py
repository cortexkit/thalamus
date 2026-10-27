#!/usr/bin/env python3
"""Build a private OpenCode 1.18.35 data folder holding one long, finished session.

The scaling benchmark compares OpenCode steps on a session of 1,000 messages with
the same steps on a session of 150,000 messages. This file makes those sessions.

How a session is made
---------------------
`generate_export` writes the JSON file that OpenCode's own `opencode export`
prints and `opencode import` reads: `{"info": session, "messages": [{"info",
"parts"}]}` (packages/opencode/src/cli/cmd/import.ts:92 and :167-226 in the
pinned 1.18.35 source). `build` then runs the real `opencode import` on it in a
private sandbox, so the database rows are exactly the rows OpenCode itself writes
for that session; nothing here writes OpenCode's SQLite tables.

The session is a realistic mix of finished turns: a user text message, then one
assistant message per model step. Steps carry reasoning, text, and completed tool
calls whose outputs vary in size, with an occasional very large output. With a
marker (stock reference runs only), a completed compaction sits before the last W
messages: a user message holding a `compaction` part and the assistant summary
answering it (`summary: true`, `finish` set, no error), which is what
`filterCompacted` (packages/opencode/src/session/message-v2.ts:534-585) treats as
the start of the model's window. Exactly W finished messages follow it.

A session handed to the module's runner never carries a marker. `import_into_host`
runs the real `opencode import` on a stopped runner host, in that host's own
environment and folder, into the session the runner created, with the messages
retimed to follow the runner's first turn; the runner then places its own cut
before the last W messages through its normal cut path.

The W messages after the marker are generated from the seed alone, independent of
N, so a 1,000-message and a 150,000-message session built from the same seed send
the model the same window. Any difference between their step times then comes
from session length, which is what the benchmark measures.

Determinism and caching
-----------------------
Every id, timestamp and byte comes from `random.Random` seeded with the seed, so
one (N, W, seed) always produces the same export file, byte for byte; the file's
SHA-256 is recorded in the cache manifest. A built folder is cached under
`<root>/cache/<key>/`, keyed by everything that shapes it (including the OpenCode
version and the sandbox path, since OpenCode stores absolute paths), so the
150,000-message folder is imported once and then copied for every run.

The sandbox always lives at `<root>/sandbox`, and both the import and every later
run use that same absolute path, so the session's stored directory and project
match the folder OpenCode is started in.

Isolation
---------
Every OpenCode and git process gets an environment built from an allowlist: a
private HOME, XDG folders, TMPDIR and config file under the sandbox; no operator
OpenCode settings, credentials, plugins, or database. The project folder is its
own git repository, so OpenCode's project discovery stops there instead of
walking up into whatever checkout holds the sandbox.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator

# Bump when anything about the generated content changes, so stale caches are not reused.
SEEDER_VERSION = 2
OPENCODE_VERSION = "1.18.35"
# The fake model provider the seeded messages name, and the one every run configures.
PROVIDER_ID = "probe"
MODEL_ID = "probe"
# 2025-01-01T00:00:00Z. Seeded messages must be older than anything a later run creates,
# because OpenCode orders a session's messages by creation time, then id.
BASE_MS = 1_735_689_600_000
BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
TOOLS = ("read", "bash", "grep", "glob", "edit")


@dataclass(frozen=True)
class Profile:
    """Everything that decides a seeded session's content."""

    n: int
    w: int
    seed: int = 1
    # One tool output in this many is `large_bytes` long.
    large_every: int = 1000
    large_bytes: int = 131_072
    # Whether the file itself holds a completed compaction marker before the last W
    # messages. Sessions handed to the runner never do: the runner places its own cut.
    marker: bool = True

    def check(self) -> None:
        if self.w < 0 or self.n < self.w + (2 if self.marker else 0):
            raise ValueError("need N >= W + 2 with a marker (it is two messages), N >= W without")
        # Turns are a user message plus at least one assistant message, so neither the
        # history before the marker nor the window after it can be exactly one message.
        if self.history_len() == 1 or self.w == 1:
            raise ValueError("the history before the marker and the window after it "
                             "must each be 0 or at least 2 messages")
        if self.large_every < 1 or self.large_bytes < 1:
            raise ValueError("large_every and large_bytes must be positive")

    def history_len(self) -> int:
        """Messages before the compaction marker, or before the last W without one."""
        return self.n - self.w - (2 if self.marker else 0)


class Ids:
    """OpenCode's identifier format, made deterministic.

    OpenCode ids are a prefix, 12 hex digits encoding `timestamp * 0x1000 + counter`
    (inverted for descending ids), and 14 random base-62 characters
    (packages/schema/src/identifier.ts:14-30). Ascending ids sort by creation time,
    which OpenCode relies on to order parts inside a message. Here the timestamp is
    the seeded clock and the random tail comes from the seeded generator.
    """

    def __init__(self, rng: random.Random):
        self.rng = rng
        self.last = -1
        self.counter = 0

    def make(self, prefix: str, timestamp_ms: int, descending: bool = False) -> str:
        if timestamp_ms != self.last:
            self.last = timestamp_ms
            self.counter = 0
        self.counter += 1
        current = timestamp_ms * 0x1000 + self.counter
        value = ~current if descending else current
        stamp = "".join(f"{(value >> (40 - 8 * index)) & 0xFF:02x}" for index in range(6))
        tail = "".join(BASE62[self.rng.randrange(256) % 62] for _ in range(14))
        return f"{prefix}_{stamp}{tail}"


def corpus(rng: random.Random, size: int = 1 << 20) -> str:
    """A block of code- and prose-like ASCII lines that every text is sliced from.

    Slicing one seeded block is far faster than drawing every word, which matters at
    a few hundred megabytes, and it is just as deterministic.
    """
    words = ("the", "session", "message", "tool", "output", "return", "value", "error",
             "config", "path", "read", "write", "step", "model", "runner", "plugin",
             "fn", "let", "const", "if", "else", "for", "match", "struct", "impl",
             "async", "await", "self", "None", "Some", "Ok", "Err", "=>", "{", "}",
             "(", ")", ";", "//", "assert", "json", "bytes", "index", "cache")
    out = io.StringIO()
    length = 0
    while length < size:
        line = " ".join(rng.choice(words) for _ in range(rng.randint(3, 14)))
        line = " " * (4 * rng.randint(0, 3)) + line + "\n"
        out.write(line)
        length += len(line)
    return out.getvalue()[:size]


class Text:
    """Deterministic text of a requested length, sliced from a seeded corpus."""

    def __init__(self, rng: random.Random):
        self.rng = rng
        self.block = corpus(random.Random(rng.random()))

    def take(self, size: int) -> str:
        block = self.block
        start = self.rng.randrange(len(block))
        if size <= len(block) - start:
            return block[start:start + size]
        out = [block[start:]]
        remaining = size - (len(block) - start)
        while remaining > 0:
            piece = block[:remaining]
            out.append(piece)
            remaining -= len(piece)
        return "".join(out)


class Generator:
    """Writes one session's messages in order, keeping the seeded clock and ids."""

    def __init__(self, profile: Profile, session_id: str, project: str):
        self.profile = profile
        self.session_id = session_id
        self.project = project
        self.clock = BASE_MS
        self.tool_outputs = 0
        self.call = 0
        self.call_prefix = "call_"

    def tick(self, rng: random.Random, low: int, high: int) -> int:
        self.clock += rng.randint(low, high)
        return self.clock

    def part(self, ids: Ids, message_id: str, at: int, body: dict) -> dict:
        return {"id": ids.make("prt", at), "sessionID": self.session_id,
                "messageID": message_id, **body}

    def user(self, ids: Ids, rng: random.Random, text: Text, parts=None) -> dict:
        at = self.tick(rng, 5_000, 120_000)
        message_id = ids.make("msg", at)
        info = {"id": message_id, "sessionID": self.session_id, "role": "user",
                "time": {"created": at}, "agent": "build",
                "model": {"providerID": PROVIDER_ID, "modelID": MODEL_ID}}
        if parts is None:
            prompt = text.take(rng.randint(40, 600))
            parts = [{"type": "text", "text": prompt, "time": {"start": at, "end": at}}]
        return {"info": info, "parts": [self.part(ids, message_id, at, body) for body in parts]}

    def tool_size(self, rng: random.Random) -> int:
        """Most outputs are short, some are pages long, and one in `large_every` is huge."""
        self.tool_outputs += 1
        if self.tool_outputs % self.profile.large_every == 0:
            return self.profile.large_bytes
        roll = rng.random()
        if roll < 0.70:
            return rng.randint(64, 768)
        if roll < 0.95:
            return rng.randint(768, 4_096)
        return rng.randint(4_096, 16_384)

    def assistant(self, ids: Ids, rng: random.Random, text: Text, parent: str,
                  last: bool, summary: str | None = None) -> dict:
        created = self.tick(rng, 500, 20_000)
        message_id = ids.make("msg", created)
        at = created
        bodies = [{"type": "step-start"}]
        stamps = [at]
        if summary is None and rng.random() < 0.6:
            start = at = at + rng.randint(1, 400)
            at += rng.randint(50, 3_000)
            bodies.append({"type": "reasoning", "text": text.take(rng.randint(80, 1_500)),
                           "time": {"start": start, "end": at}})
            stamps.append(start)
        if summary is not None or last or rng.random() < 0.5:
            at += rng.randint(1, 400)
            body = summary if summary is not None else text.take(rng.randint(20, 1_500))
            bodies.append({"type": "text", "text": body, "time": {"start": at, "end": at}})
            stamps.append(at)
        if not last and summary is None:
            for _ in range(1 if rng.random() < 0.8 else rng.randint(2, 3)):
                tool = rng.choice(TOOLS)
                self.call += 1
                start = at = at + rng.randint(1, 400)
                at += rng.randint(5, 4_000)
                bodies.append({
                    "type": "tool", "callID": f"{self.call_prefix}{self.call:08d}", "tool": tool,
                    "state": {
                        "status": "completed",
                        "input": {"path": f"src/module_{rng.randrange(400)}.rs",
                                  "pattern": text.take(rng.randint(4, 40)).strip() or "x"},
                        "output": text.take(self.tool_size(rng)),
                        "title": f"{tool} src/module_{rng.randrange(400)}.rs",
                        "metadata": {},
                        "time": {"start": start, "end": at},
                    },
                })
                stamps.append(start)
        at += rng.randint(1, 200)
        output = rng.randint(10, 2_000)
        tokens = {"input": rng.randint(1_000, 60_000), "output": output,
                  "reasoning": 0, "cache": {"read": 0, "write": 0}}
        finish = "stop" if (last or summary is not None) else "tool-calls"
        bodies.append({"type": "step-finish", "reason": finish, "cost": 0, "tokens": tokens})
        stamps.append(at)
        self.clock = max(self.clock, at)
        info = {"id": message_id, "sessionID": self.session_id, "role": "assistant",
                "time": {"created": created, "completed": at}, "parentID": parent,
                "modelID": MODEL_ID, "providerID": PROVIDER_ID,
                "mode": "compaction" if summary is not None else "build",
                "agent": "compaction" if summary is not None else "build",
                "path": {"cwd": self.project, "root": self.project},
                "cost": 0, "tokens": tokens, "finish": finish}
        if summary is not None:
            info["summary"] = True
        # Part ids are minted at each part's own time, in order, so they ascend inside the
        # message as OpenCode's own ids do.
        parts = [self.part(ids, message_id, stamp, body) for stamp, body in zip(stamps, bodies)]
        return {"info": info, "parts": parts}

    def turns(self, ids: Ids, rng: random.Random, text: Text, count: int) -> Iterator[dict]:
        """Exactly `count` messages as whole finished turns: a user message, then one
        assistant message per step, the last one finishing with `stop`."""
        remaining = count
        while remaining:
            length = rng.randint(2, min(remaining, 7))
            # Never leave a single message over: it could not form a turn.
            if remaining - length == 1:
                length = length + 1 if length < remaining else length - 1
            user = self.user(ids, rng, text)
            yield user
            for step in range(length - 1):
                yield self.assistant(ids, rng, text, user["info"]["id"], step == length - 2)
            remaining -= length

    def marker(self, ids: Ids, rng: random.Random, text: Text) -> Iterator[dict]:
        """The completed compaction: OpenCode's compaction user message (as
        `SessionCompaction.create` writes it, packages/opencode/src/session/compaction.ts:559-582)
        and the finished summary answering it (compaction.ts:393-419)."""
        user = self.user(ids, rng, text, parts=[{"type": "compaction", "auto": True}])
        yield user
        summary = "## Summary\n\n" + text.take(2_000)
        yield self.assistant(ids, rng, text, user["info"]["id"], True, summary=summary)


def session_info(profile: Profile, session_id: str, project: str, first: int, last: int) -> dict:
    # `opencode import` replaces projectID, directory and path with the importing folder's
    # own (import.ts:179-184); they are filled here only so the file is a valid export.
    return {"id": session_id, "slug": f"scaling-{profile.n}-{profile.w}-{profile.seed}",
            "projectID": "global", "directory": project,
            "title": f"Scaling seed N={profile.n} W={profile.w} seed={profile.seed}",
            "version": OPENCODE_VERSION, "time": {"created": first, "updated": last}}


def messages(profile: Profile, project: str) -> tuple[str, Iterator[dict], Generator]:
    """The session id and an iterator over all N messages, oldest first."""
    profile.check()
    root = random.Random(f"opencode-scaling:{profile.seed}")
    # Separate streams, so the window's content depends on the seed alone and not on how
    # much history came before it.
    history_rng = random.Random(root.random())
    window_rng = random.Random(root.random())
    ids = Ids(random.Random(root.random()))
    # The marker has its own stream, so the window is the same with or without one.
    marker_rng = random.Random(root.random())
    session_id = ids.make("ses", BASE_MS, descending=True)
    generator = Generator(profile, session_id, project)
    history_text = Text(history_rng)
    window_text = Text(window_rng)

    def all_messages() -> Iterator[dict]:
        yield from generator.turns(ids, history_rng, history_text, profile.history_len())
        if profile.marker:
            yield from generator.marker(ids, marker_rng, Text(marker_rng))
        # The window's tool-size and call counters restart too, so its large outputs and
        # call ids are the same whatever N is; the call-id prefix keeps them distinct from
        # the history's.
        generator.tool_outputs = 0
        generator.call = 0
        generator.call_prefix = "callw"
        yield from generator.turns(ids, window_rng, window_text, profile.w)

    return session_id, all_messages(), generator


def generate_export(profile: Profile, project: str, path: Path) -> dict:
    """Stream the export file for `profile` to `path`; returns its summary."""
    session_id, stream, generator = messages(profile, project)
    digest = hashlib.sha256()
    count = 0
    parts = 0
    first = None
    marker_index = None
    with path.open("w", encoding="utf-8") as handle:
        def write(chunk: str) -> None:
            handle.write(chunk)
            digest.update(chunk.encode())

        # Messages are written as they are generated, so the file never sits in memory.
        # The session info needs the first and last message times, so it is written after
        # the messages; JSON objects are unordered, so `info` may come last.
        write('{"messages":[')
        for message in stream:
            info = message["info"]
            if first is None:
                first = info["time"]["created"]
            if any(part["type"] == "compaction" for part in message["parts"]):
                marker_index = count
            write(("," if count else "") + json.dumps(message, separators=(",", ":")))
            count += 1
            parts += len(message["parts"])
        info = session_info(profile, session_id, project, first or BASE_MS, generator.clock)
        write('],"info":' + json.dumps(info, separators=(",", ":")) + "}")
    window = count - marker_index - 2 if marker_index is not None else profile.w
    return {"session_id": session_id, "messages": count, "parts": parts,
            "marker_index": marker_index, "window": window,
            "export_sha256": digest.hexdigest(), "export_bytes": path.stat().st_size}


def window_after_marker(messages: list[dict]) -> list[dict]:
    """The messages after the last completed compaction's summary.

    A small restatement of `filterCompacted` (message-v2.ts:534-556) for the case this
    seeder builds, used by the tests to check the marker really is a completed one: the
    newest user message holding a compaction part whose summary answer has finished
    without an error ends the scan, and everything newer than that summary is the window.
    """
    completed = set()
    for index in range(len(messages) - 1, -1, -1):
        info = messages[index]["info"]
        if info["role"] == "assistant" and info.get("summary") and info.get("finish") \
                and not info.get("error"):
            completed.add(info["parentID"])
        if info["role"] == "user" and info["id"] in completed and any(
                part["type"] == "compaction" for part in messages[index]["parts"]):
            summary = next(i for i in range(index + 1, len(messages))
                           if messages[i]["info"].get("parentID") == info["id"]
                           and messages[i]["info"].get("summary"))
            return messages[summary + 1:]
    return messages


# ---------------------------------------------------------------------------
# Private sandbox and the real `opencode import`
# ---------------------------------------------------------------------------

SANDBOX_DIRS = ("home", "config", "data", "state", "cache", "tmp", "project")


def refuse_port(port: int) -> int:
    """Port 9999 belongs to the operator's own gateway; nothing here may use it."""
    if port == 9999:
        raise RuntimeError("refusing the operator's port 9999")
    return port


def private_env(sandbox: Path) -> dict:
    """An allowlisted environment for OpenCode and git inside `sandbox`.

    Nothing is copied from the caller's environment except PATH and locale, so no
    operator OpenCode flag, config, credential or home folder reaches the child.
    """
    env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ}
    env.update({
        "HOME": str(sandbox / "home"),
        "XDG_CONFIG_HOME": str(sandbox / "config"),
        "XDG_DATA_HOME": str(sandbox / "data"),
        "XDG_STATE_HOME": str(sandbox / "state"),
        "XDG_CACHE_HOME": str(sandbox / "cache"),
        "TMPDIR": str(sandbox / "tmp"),
        "OPENCODE_CONFIG": str(sandbox / "opencode.json"),
        "OPENCODE_DISABLE_AUTOUPDATE": "true",
        "OPENCODE_DISABLE_MODELS_FETCH": "true",
        "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
        "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
        "OPENCODE_DISABLE_EXTERNAL_SKILLS": "true",
        # The benchmark must measure steps over the seeded history, so OpenCode may not
        # compact or prune it mid-run.
        "OPENCODE_DISABLE_AUTOCOMPACT": "true",
        "OPENCODE_DISABLE_PRUNE": "true",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
    })
    return env


def opencode_config(model_port: int | None = None, plugin: Path | None = None) -> dict:
    """The private config: only the loopback fake provider, and optionally one plugin."""
    base = f"http://127.0.0.1:{refuse_port(model_port)}/v1" if model_port else "http://127.0.0.1:9/v1"
    config = {
        "$schema": "https://opencode.ai/config.json",
        "model": f"{PROVIDER_ID}/{MODEL_ID}",
        "enabled_providers": [PROVIDER_ID],
        "share": "disabled",
        "autoupdate": False,
        "provider": {PROVIDER_ID: {
            "npm": "@ai-sdk/openai-compatible", "name": "Loopback scaling model",
            "options": {"baseURL": base, "apiKey": "fake"},
            "models": {MODEL_ID: {"name": "Scaling probe",
                                  "limit": {"context": 1_000_000, "output": 4_096}}},
        }},
    }
    if plugin is not None:
        config["plugin"] = [plugin.resolve().as_uri()]
    return config


def seed_config_dir(directory: Path, version: str = OPENCODE_VERSION) -> None:
    """Leave OpenCode's config folder in the state where its startup `npm install` does
    nothing, as the module's private host does
    (crates/thalamus-harness-opencode/src/host/config_dirs.rs:126-150). Otherwise OpenCode
    1.x installs `@opencode-ai/plugin` from the registry before it loads any plugin."""
    (directory / "node_modules").mkdir(parents=True, exist_ok=True)
    dependencies = {"@opencode-ai/plugin": version}
    (directory / "package.json").write_text(json.dumps({"dependencies": dependencies}, indent=2) + "\n")
    (directory / "package-lock.json").write_text(json.dumps({
        "lockfileVersion": 3, "requires": True,
        "packages": {"": {"dependencies": dependencies}}}, indent=2) + "\n")
    (directory / ".gitignore").write_text(
        "node_modules\npackage.json\npackage-lock.json\nbun.lock\n.gitignore")


def fresh_sandbox(sandbox: Path) -> None:
    if sandbox.exists():
        shutil.rmtree(sandbox)
    for name in SANDBOX_DIRS:
        (sandbox / name).mkdir(parents=True, mode=0o700)
    seed_config_dir(sandbox / "config" / "opencode")
    env = private_env(sandbox)
    # A fixed commit gives the project a stable root commit, which OpenCode uses as the
    # project id, and stops OpenCode's upward project search at this folder.
    env.update({"GIT_AUTHOR_DATE": "2025-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2025-01-01T00:00:00Z"})
    project = sandbox / "project"
    for command in (["git", "init", "-q"],
                    ["git", "-c", "user.name=seed", "-c", "user.email=seed@localhost",
                     "commit", "-q", "--allow-empty", "-m", "scaling seed"]):
        subprocess.run(command, cwd=project, env=env, check=True)
    (sandbox / "opencode.json").write_text(json.dumps(opencode_config(), indent=2))


def opencode_version(binary: Path, sandbox: Path) -> str:
    result = subprocess.run([str(binary), "--version"], env=private_env(sandbox),
                            capture_output=True, text=True, timeout=120, check=True)
    return result.stdout.strip().splitlines()[-1].strip()


def database_file(data: Path) -> Path:
    """OpenCode names its database after its release channel (opencode.db for releases,
    packages/core/src/database/database.ts:43-55), so take the one that exists."""
    found = sorted(p for p in (data / "opencode").glob("*.db"))
    if len(found) != 1:
        raise RuntimeError(f"expected one OpenCode database in {data / 'opencode'}, found {found}")
    return found[0]


def count_rows(db: Path, session_id: str) -> tuple[int, int]:
    with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        messages = conn.execute("SELECT count(*) FROM message WHERE session_id=?", (session_id,)).fetchone()[0]
        parts = conn.execute("SELECT count(*) FROM part WHERE session_id=?", (session_id,)).fetchone()[0]
    return messages, parts


def cache_key(profile: Profile, version: str, sandbox: Path) -> str:
    material = json.dumps({"seeder": SEEDER_VERSION, "opencode": version,
                           "profile": asdict(profile), "sandbox": str(sandbox)}, sort_keys=True)
    return hashlib.sha256(material.encode()).hexdigest()[:20]


def copy_tree(source: Path, target: Path) -> None:
    """Copy a seeded folder; on macOS a copy-on-write clone, so 150,000 messages copy at once."""
    if target.exists():
        shutil.rmtree(target)
    if sys.platform == "darwin":
        subprocess.run(["cp", "-cR", str(source), str(target)], check=True)
    else:
        shutil.copytree(source, target, symlinks=True)


def build(binary: Path, root: Path, profile: Profile, keep_export: bool = False) -> dict:
    """The cached seeded folder for `profile`, importing it first when it is not cached."""
    root = root.resolve()
    sandbox = root / "sandbox"
    cache = root / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    fresh_sandbox(sandbox)
    version = opencode_version(binary, sandbox)
    if version != OPENCODE_VERSION:
        raise RuntimeError(f"{binary} is OpenCode {version}; this rig is pinned to {OPENCODE_VERSION}")
    key = cache_key(profile, version, sandbox)
    entry = cache / key
    manifest_path = entry / "manifest.json"
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        manifest["cached"] = True
        return manifest
    partial = cache / f".{key}.partial"
    if partial.exists():
        shutil.rmtree(partial)
    partial.mkdir()
    export = partial / "export.json"
    started = time.monotonic()
    summary = generate_export(profile, str(sandbox / "project"), export)
    generated = time.monotonic() - started
    started = time.monotonic()
    result = subprocess.run([str(binary), "import", str(export)], cwd=sandbox / "project",
                            env=private_env(sandbox), capture_output=True, text=True)
    imported = time.monotonic() - started
    if result.returncode != 0 or f"Imported session: {summary['session_id']}" not in result.stdout:
        raise RuntimeError(f"opencode import failed ({result.returncode}):\n"
                           f"{result.stdout[-2000:]}\n{result.stderr[-4000:]}")
    db = database_file(sandbox / "data")
    stored = count_rows(db, summary["session_id"])
    if stored != (summary["messages"], summary["parts"]):
        raise RuntimeError(f"import stored {stored} (messages, parts); "
                           f"the export holds {(summary['messages'], summary['parts'])}")
    # Fold OpenCode's write-ahead log into the database file, so the cached folder is one
    # self-contained file that copies and reads cleanly.
    with closing(sqlite3.connect(db, timeout=60)) as conn:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    if not keep_export:
        export.unlink()
    shutil.move(str(sandbox), str(partial / "tree"))
    manifest = {
        "key": key, "seeder_version": SEEDER_VERSION, "opencode_version": version,
        "profile": asdict(profile), "sandbox": str(sandbox),
        "database": str(db.relative_to(sandbox)), "project": str(sandbox / "project"),
        **summary, "generate_seconds": round(generated, 3), "import_seconds": round(imported, 3),
    }
    (partial / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    partial.rename(entry)
    manifest["cached"] = False
    return manifest


def materialize(root: Path, manifest: dict) -> Path:
    """A fresh copy of the cached folder at the sandbox path it was imported at."""
    root = root.resolve()
    sandbox = Path(manifest["sandbox"])
    if sandbox != root / "sandbox":
        raise RuntimeError(f"the cache was built for {sandbox}, not {root / 'sandbox'}")
    copy_tree(root / "cache" / manifest["key"] / "tree", sandbox)
    return sandbox


# ---------------------------------------------------------------------------
# Seeding a runner host's own session through `opencode import`
# ---------------------------------------------------------------------------

# Messages that share one millisecond in a session handed to a runner host. 150,000
# messages then span under 19 seconds, so the whole seeded history fits between the
# session's first turn and the next prompt; see `retimed`.
PER_MS = 8


def retimed(stream: Iterator[dict], session_id: str, start_ms: int,
            per_ms: int = PER_MS) -> Iterator[dict]:
    """`stream`'s messages, content unchanged, moved into session `session_id` and onto a
    clock that starts at `start_ms`, with `per_ms` messages per millisecond.

    A runner host's session already holds the runner's first turn, and OpenCode orders
    a session's messages by creation time, then id (packages/opencode/src/session/
    message-v2.ts:452). Seeded messages must sort after that turn and before the next
    prompt, so their clock starts after the first turn and spans seconds instead of the
    weeks the generator's clock spans. Every time a message or part carries becomes its
    message's time. Ids are minted again in OpenCode's format for the new clock, in the
    order the generator wrote them, so they still ascend (packages/schema/src/
    identifier.ts:14-30); each keeps its random tail, and `parentID` and `messageID`
    follow the new ids.
    """
    last = -1
    counter = 0
    renamed: dict[str, str] = {}
    minted: set[str] = set()

    def mint(old: str, ms: int) -> str:
        nonlocal last, counter
        if ms != last:
            last, counter = ms, 0
        counter += 1
        if counter >= 0x1000:
            raise ValueError("too many ids in one millisecond; lower per_ms")
        value = ms * 0x1000 + counter
        prefix, _, rest = old.partition("_")
        stamp = "".join(f"{(value >> (40 - 8 * index)) & 0xFF:02x}" for index in range(6))
        new = f"{prefix}_{stamp}{rest[12:]}"
        renamed[old] = new
        minted.add(new)
        return new

    def stamp_times(holder: dict, ms: int) -> None:
        times = holder.get("time")
        if isinstance(times, dict):
            for key in times:
                times[key] = ms

    for index, message in enumerate(stream):
        ms = start_ms + index // per_ms
        info = message["info"]
        info["id"] = mint(info["id"], ms)
        info["sessionID"] = session_id
        if "parentID" in info:
            # The generator reads a user message's id after this loop has renamed it in
            # place, so a parent may already carry its new id.
            parent = renamed.get(info["parentID"], info["parentID"])
            if parent not in minted:
                raise ValueError(f"{info['id']} answers {parent}, which came before no message")
            info["parentID"] = parent
        stamp_times(info, ms)
        for part in message["parts"]:
            part["id"] = mint(part["id"], ms)
            part["messageID"] = info["id"]
            part["sessionID"] = session_id
            stamp_times(part, ms)
            if isinstance(part.get("state"), dict):
                stamp_times(part["state"], ms)
        yield message


def session_export(profile: Profile, session_id: str, start_ms: int, directory: str,
                   path: Path, per_ms: int = PER_MS) -> dict:
    """Write an `opencode export` file whose session is `session_id` and whose messages
    are `profile`'s, retimed to start at `start_ms` (see `retimed`). Without a marker in
    the profile, `cut_mid` names the last message before the newest W, where the runner
    is asked to cut; it is None when there is no history before them."""
    if profile.marker:
        raise ValueError("a session handed to the runner carries no marker; the runner cuts")
    _, stream, _ = messages(profile, directory)
    history = profile.history_len()
    count = parts = 0
    cut_mid = last_mid = None
    head_mids: list[str] = []
    tail_mids: list[str] = []
    with path.open("w", encoding="utf-8") as handle:
        handle.write('{"messages":[')
        for message in retimed(stream, session_id, start_ms, per_ms):
            handle.write(("," if count else "") + json.dumps(message, separators=(",", ":")))
            count += 1
            parts += len(message["parts"])
            last_mid = message["info"]["id"]
            if len(head_mids) < 3:
                head_mids.append(last_mid)
            tail_mids = (tail_mids + [last_mid])[-6:]
            if count == history:
                cut_mid = last_mid
        last_ms = start_ms + (count - 1) // per_ms if count else start_ms
        # `opencode import` replaces projectID, directory and path with the importing
        # folder's own, and on an existing id changes nothing else of the session
        # (packages/opencode/src/cli/cmd/import.ts:179-194).
        info = {"id": session_id, "slug": f"scaling-{profile.n}-{profile.w}-{profile.seed}",
                "projectID": "global", "directory": directory, "title": "Scaling seed",
                "version": OPENCODE_VERSION, "time": {"created": start_ms, "updated": last_ms}}
        handle.write('],"info":' + json.dumps(info, separators=(",", ":")) + "}")
    return {"messages": count, "parts": parts, "history": history, "window": count - history,
            "cut_mid": cut_mid, "last_mid": last_mid, "head_mids": head_mids, "tail_mids": tail_mids,
            "first_ms": start_ms, "last_ms": last_ms,
            "export_bytes": path.stat().st_size}


def host_env(state_dir: Path, config: Path, tmp: Path) -> dict:
    """The environment the module launches its private OpenCode 1 host with
    (crates/thalamus-harness-opencode/src/host.rs:1104-1142), so `opencode import` opens
    the host's own database and resolves the same project, except for the config file:
    the import gets one without the plugin, which has no bridge to talk to here."""
    env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ}
    env.update({
        "HOME": str(state_dir / "home"),
        "XDG_CONFIG_HOME": str(state_dir / "config"),
        "XDG_DATA_HOME": str(state_dir / "data"),
        "XDG_STATE_HOME": str(state_dir / "state"),
        "XDG_CACHE_HOME": str(state_dir / "cache"),
        "OPENCODE_CONFIG": str(config),
        "OPENCODE_DISABLE_AUTOUPDATE": "true",
        "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
        "OPENCODE_DISABLE_EXTERNAL_SKILLS": "true",
        "OPENCODE_DISABLE_DEFAULT_PLUGINS": "true",
        "OPENCODE_DISABLE_MODELS_FETCH": "true",
        "TMPDIR": str(tmp),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
    })
    return env


def session_row(db: Path, session_id: str) -> dict | None:
    """A read-only look at the fields `opencode import` may change on an existing session."""
    with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
        row = conn.execute("SELECT project_id, directory FROM session WHERE id=?",
                           (session_id,)).fetchone()
    return None if row is None else {"project_id": row[0], "directory": row[1]}


def import_into_host(binary: Path, state_dir: Path, session_id: str, profile: Profile,
                     start_ms: int, scratch: Path) -> dict:
    """Seed a stopped runner host's own session with `profile`'s messages through the real
    `opencode import`, run in the host's environment and working folder.

    The rows are the ones OpenCode's import writes (import.ts:196-224); nothing here
    writes OpenCode's tables. The host must be stopped. The session's project and folder
    are read before and after and must not change, and the session must gain exactly the
    file's messages and parts."""
    state_dir = state_dir.resolve()
    work = state_dir / "work"
    if not (work / ".git").is_dir():
        raise RuntimeError(f"{work} is not a private host's session folder")
    db = database_file(state_dir / "data")
    before = session_row(db, session_id)
    if before is None:
        raise RuntimeError(f"{db} has no session {session_id}")
    counts_before = count_rows(db, session_id)
    scratch.mkdir(parents=True, exist_ok=True)
    (scratch / "tmp").mkdir(exist_ok=True)
    config = scratch / "import-config.json"
    config.write_text(json.dumps(opencode_config(), indent=2))
    export = scratch / "export.json"
    started = time.monotonic()
    summary = session_export(profile, session_id, start_ms, str(work), export)
    generated = time.monotonic() - started
    started = time.monotonic()
    result = subprocess.run([str(binary), "import", str(export)], cwd=work,
                            env=host_env(state_dir, config, scratch / "tmp"),
                            capture_output=True, text=True)
    imported = time.monotonic() - started
    export.unlink(missing_ok=True)
    if result.returncode != 0 or f"Imported session: {session_id}" not in result.stdout:
        raise RuntimeError(f"opencode import failed ({result.returncode}):\n"
                           f"{result.stdout[-2000:]}\n{result.stderr[-4000:]}")
    after = session_row(db, session_id)
    if after != before:
        raise RuntimeError(f"opencode import changed the session's project or folder: "
                           f"{before} -> {after}")
    counts_after = count_rows(db, session_id)
    gained = (counts_after[0] - counts_before[0], counts_after[1] - counts_before[1])
    if gained != (summary["messages"], summary["parts"]):
        raise RuntimeError(f"import added {gained} (messages, parts); "
                           f"the file holds {(summary['messages'], summary['parts'])}")
    return {**summary, "session_id": session_id, "opencode_version": OPENCODE_VERSION,
            "profile": asdict(profile), "database": str(db), "session": before,
            "rows_before": counts_before, "rows_after": counts_after,
            "generate_seconds": round(generated, 3), "import_seconds": round(imported, 3)}


def default_root() -> Path:
    # Under the repository's ignored target folder; the project inside is its own git
    # repository, so OpenCode never treats this checkout as its project.
    return Path(__file__).resolve().parents[2] / "target" / "opencode-scaling"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    export = sub.add_parser("export", help="write the export file only (no OpenCode needed)")
    build_cmd = sub.add_parser("build", help="import into a cached private data folder")
    into = sub.add_parser("import-into", help="import the session, retimed, into a stopped "
                          "runner host's own session through `opencode import`")
    for command in (export, build_cmd, into):
        command.add_argument("--n", type=int, required=True, help="messages in the session")
        command.add_argument("--w", type=int, required=True,
                             help="messages after the marker, or after the runner's cut point")
        command.add_argument("--seed", type=int, default=1)
        command.add_argument("--large-every", type=int, default=Profile.large_every)
        command.add_argument("--large-bytes", type=int, default=Profile.large_bytes)
    for command in (export, build_cmd):
        command.add_argument("--no-marker", action="store_true",
                             help="no compaction marker before the last W messages")
    export.add_argument("--project", default="/scaling/project")
    export.add_argument("--out", type=Path, required=True)
    build_cmd.add_argument("--root", type=Path, default=default_root())
    build_cmd.add_argument("--keep-export", action="store_true")
    into.add_argument("--state-dir", type=Path, required=True, help="the stopped host's state folder")
    into.add_argument("--session", required=True, help="the host's native session id")
    into.add_argument("--start-ms", type=int, required=True,
                      help="creation time of the first seeded message, after the session's last")
    into.add_argument("--scratch", type=Path, required=True, help="a folder outside the host's")
    # The resource watchdog shares stdout with this script, so the result goes to a file.
    into.add_argument("--manifest", type=Path, required=True, help="where the result JSON goes")
    args = parser.parse_args(argv)
    marker = args.command != "import-into" and not args.no_marker
    profile = Profile(args.n, args.w, args.seed, args.large_every, args.large_bytes, marker)
    if args.command == "export":
        print(json.dumps(generate_export(profile, args.project, args.out), indent=2))
        return 0
    binary = os.environ.get("THALAMUS_OPENCODE_BIN")
    if not binary:
        parser.error("set THALAMUS_OPENCODE_BIN to the OpenCode 1.18.35 binary")
    if args.command == "import-into":
        manifest = import_into_host(Path(binary), args.state_dir, args.session, profile,
                                    args.start_ms, args.scratch)
        args.manifest.write_text(json.dumps(manifest, indent=2) + "\n")
        return 0
    manifest = build(Path(binary), args.root, profile, args.keep_export)
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from probes.linux_resource_watchdog import guard_entrypoint
    guard_entrypoint(__file__, "opencode-scaling-seed")
    sys.exit(main())
