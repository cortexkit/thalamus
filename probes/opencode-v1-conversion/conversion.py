#!/usr/bin/env python3
"""Measure OpenCode 2.2.3's own conversion of a synthetic OpenCode 1 database.

When OpenCode 2.2.3 opens a database that still has OpenCode 1's `session`, `message`
and `part` tables and no finished `migration.v1-v2` entry in `kv`, it converts every
OpenCode 1 session into its own `session_v2` / `session_message` rows, in place, in a
background task that starts with the server. This driver builds an OpenCode 1 database
of a chosen size, prepares a working copy the way a move would, lets a private
OpenCode 2.2.3 server convert it, and checks the converted rows against a model of the
conversion written from OpenCode 2.2.3's source
(`packages/core/src/database/v1-migration.bun.ts`, tag v2.2.3).

Python 3.9+ standard library only. Run it on a Linux build server, never on a
development machine: it writes gigabytes below `--root`, which must be outside the
checkout. See README.md for the modes and what each output means.
"""

import argparse
import base64
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import re
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = Path(__file__).resolve().parent

# The schema migrations a real OpenCode 1 store had recorded in its `migration`
# table: 47 rows, the first 47 of OpenCode 2.2.3's list in
# packages/core/src/database/migration/. The real store's schema (schema.sql) matches
# that point: `project` has no `time_active` yet (added by the 48th) and
# `session_pending` still exists (dropped by the 54th). On start-up OpenCode 2.2.3
# applies the 11 later ones before the conversion.
APPLIED_MIGRATIONS = """
20260127222353_familiar_lady_ursula 20260211171708_add_project_commands
20260213144116_wakeful_the_professor 20260225215848_workspace
20260227213759_add_session_workspace_id 20260228203230_blue_harpoon
20260303231226_add_workspace_fields 20260309230000_move_org_to_state
20260312043431_session_message_cursor 20260323234822_events 20260410174513_workspace-name
20260413175956_chief_energizer 20260423070820_add_icon_url_override
20260427172553_slow_nightmare 20260428004200_add_session_path 20260501142318_next_venus
20260504145000_add_sync_owner 20260507164347_add_workspace_time 20260510033149_session_usage
20260511000411_data_migration_state 20260511173437_session-metadata
20260601010001_normalize_storage_paths 20260601202201_amazing_prowler
20260602002951_lowly_union_jack 20260602182828_add_project_directories
20260603001617_session_message_projection_indexes
20260603040000_session_message_projection_order 20260603141458_session_input_inbox
20260603160727_jittery_ezekiel_stane 20260604172448_event_sourced_session_input
20260605003541_add_session_context_snapshot 20260605042240_add_context_epoch_agent
20260611035744_credential 20260611192811_lush_chimera 20260612174303_project_dir_strategy
20260622142730_simplify_session_context_epoch 20260622170816_reset_v2_session_state
20260622202450_simplify_session_input 20260804233008_loose_psylocke
20260805200742_import_legacy_credentials 20260808023530_workspace_domain
20260811161259_execution_claim_attempts 20260812181746_session_inbox 20260812213948_worktree
20260819222447_session_viewed_state 20260823191254_nullable_workspace_binding
20260910120000_clear_v1_session_permission
""".split()
assert len(APPLIED_MIGRATIONS) == 47

MIGRATION_KEY = "migration.v1-v2"
CREDENTIAL_TABLES = ("credential", "account", "account_state", "control_account")
PROJECT_ID = "4f3c2b1a0e9d8c7b6a5f4e3d2c1b0a9f8e7d6c5b"
PROJECT_DIR = "/work/synthetic-project"
BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
T0 = 1767225600000  # 2026-01-01T00:00:00Z in milliseconds


def emit(kind, **values):
    print(json.dumps({"kind": kind, **values}, ensure_ascii=False), flush=True)


# ---------------------------------------------------------------------------
# Synthetic OpenCode 1 data


class Ids:
    """OpenCode's identifier format (packages/schema/src/identifier.ts): a prefix,
    12 hex digits of (milliseconds * 4096 + counter), bit-inverted for descending ids,
    then 14 random base-62 characters. Message and part ids ascend with time; session
    ids descend."""

    def __init__(self, rng):
        self.rng, self.last, self.counter = rng, None, 0

    def make(self, prefix, ms, descending=False):
        if ms != self.last:
            self.last, self.counter = ms, 0
        self.counter += 1
        value = ms * 0x1000 + self.counter
        if descending:
            value = ~value
        head = "".join(f"{(value >> (40 - 8 * i)) & 0xFF:02x}" for i in range(6))
        tail = "".join(self.rng.choice(BASE62) for _ in range(14))
        return f"{prefix}_{head}{tail}"


class Text:
    """Cheap pseudo-text: slices of one fixed word soup, so gigabytes of bodies cost
    no random-number calls per character."""

    WORDS = ("the session reads a file then runs a build and checks the output before it "
             "edits the module tests pass error retry cargo index store message part tool "
             "result config path server runner host plugin bridge request response page "
             "cursor summary marker compaction ordinal digest").split()

    def __init__(self, rng):
        self.rng = rng
        self.soup = " ".join(rng.choice(self.WORDS) for _ in range(400_000))

    def __call__(self, low, high):
        size = self.rng.randint(low, high)
        start = self.rng.randrange(0, len(self.soup) - size - 1)
        return self.soup[start:start + size]


TOOLS = [("bash", 55), ("read", 15), ("bash_watch", 8), ("grep", 6), ("aft_search", 3),
         ("ctx_reduce", 2), ("board", 2), ("edit", 2), ("write", 1), ("glob", 1),
         ("room", 1), ("sidekick", 1), ("codemode", 1), ("todowrite", 1), ("task", 1)]
TOOL_NAMES = [name for name, _ in TOOLS]
TOOL_WEIGHTS = [weight for _, weight in TOOLS]


class Session:
    """One OpenCode 1 session's rows, generated in time order.

    The mix follows the member counts of a real store's newest 4,000 messages and parts
    (no content was read): about one user message in eleven; assistant messages with a
    step-start, usually a tool call, often reasoning, sometimes text, and a step-finish.
    `scale` sizes the bodies: 1.0 gives about 6 KB per message (all its JSON), the
    small background sessions use about 0.1."""

    def __init__(self, rng, ids, text, sid, count, start_ms, scale=1.0, special=True):
        self.rng, self.ids, self.text, self.sid = rng, ids, text, sid
        self.count, self.ms, self.scale, self.special = count, start_ms, scale, special
        self.messages, self.parts = [], []

    def tick(self, low=800, high=30_000):
        self.ms += self.rng.randint(low, high)
        return self.ms

    def body(self, low, high):
        return self.text(max(1, int(low * self.scale)), max(2, int(high * self.scale)))

    def add_message(self, ms, updated, data):
        mid = self.ids.make("msg", ms)
        self.messages.append((mid, self.sid, ms, updated, json.dumps(data, separators=(",", ":"))))
        return mid

    def add_part(self, mid, ms, data):
        pid = self.ids.make("prt", ms)
        self.parts.append((pid, mid, self.sid, ms, ms, json.dumps(data, separators=(",", ":"))))

    def user(self, kind="plain"):
        ms = self.tick()
        data = {"role": "user", "time": {"created": ms}, "agent": "example-agent",
                "model": {"providerID": "anthropic", "modelID": "claude-opus-5-5", "variant": "max"}}
        if kind == "plain" and self.rng.random() < 0.66:
            data["system"] = self.body(800, 2200)
        mid = self.add_message(ms, ms, data)
        if kind == "compaction":
            self.add_part(mid, ms, {"type": "compaction", "auto": True,
                                    "tail_start_id": self.messages[-4][0]})
            return mid
        if kind == "synthetic-only":
            self.add_part(mid, ms, {"type": "text", "text": self.body(200, 1200), "synthetic": True})
            return mid
        self.add_part(mid, ms, {"type": "text", "text": self.body(300, 4000)})
        if kind == "synthetic-extra":
            self.add_part(mid, ms, {"type": "text", "text": self.body(200, 800), "synthetic": True})
        if kind == "data-file":
            png = base64.b64encode(self.rng.randbytes(1500)).decode()
            self.add_part(mid, ms, {"type": "file", "mime": "image/png", "filename": "screen.png",
                                    "url": "data:image/png;base64," + png})
        if kind == "path-file":
            self.add_part(mid, ms, {"type": "file", "mime": "text/plain", "filename": "notes.txt",
                                    "url": "file://" + PROJECT_DIR + "/notes.txt",
                                    "source": {"type": "file", "path": PROJECT_DIR + "/notes.txt",
                                               "text": {"value": "@notes.txt", "start": 0, "end": 10}}})
        return mid

    def tokens(self):
        r = self.rng
        tokens = {"input": r.randint(1, 900), "output": r.randint(20, 4000),
                  "reasoning": r.randint(0, 2000),
                  "cache": {"read": r.randint(0, 200_000), "write": r.randint(0, 9_000)}}
        tokens["total"] = tokens["input"] + tokens["output"] + tokens["cache"]["read"]
        return tokens

    def tool(self, name, start, end):
        r, out = self.rng, self.body(600, 5000)
        if name in ("bash", "bash_watch"):
            state_input = {"command": "cargo test -p module " + self.body(10, 80),
                           "description": self.body(10, 60), "timeout": 600000}
            meta = {"output": out, "description": state_input["description"], "exit": 0,
                    "truncated": False, "outputPath": "/tmp/out/" + secrets.token_hex(6)}
        elif name in ("read", "write"):
            state_input = {"filePath": PROJECT_DIR + "/src/lib" + str(r.randint(1, 99)) + ".rs",
                           "startLine": r.randint(1, 400), "endLine": r.randint(401, 900)}
            if name == "write":
                state_input = {"filePath": state_input["filePath"], "content": self.body(200, 2000)}
            meta = {"truncated": False, "title": state_input["filePath"]}
        elif name == "edit":
            state_input = {"filePath": PROJECT_DIR + "/src/main.rs",
                           "edits": [{"oldString": self.body(20, 200), "newString": self.body(20, 200)}]}
            patch = self.body(200, 1500)
            meta = {"diff": patch, "truncated": False,
                    "filediff": {"file": state_input["filePath"], "patch": patch,
                                 "additions": r.randint(1, 30), "deletions": r.randint(0, 30)}}
        elif name == "grep":
            state_input = {"pattern": self.body(5, 30), "path": PROJECT_DIR, "include": "*.rs"}
            meta = {"matches": r.randint(0, 50), "truncated": False}
        else:
            state_input = {"query": self.body(10, 120), "limit": r.randint(1, 50)}
            meta = {"truncated": False}
        call = "toolu_" + "".join(r.choice(BASE62) for _ in range(24))
        native = {"anthropic": {"caller": {"type": "direct"}}}
        if r.random() < 0.002:
            state = {"status": "error", "input": state_input, "error": self.body(20, 200),
                     "time": {"start": start, "end": end}}
        else:
            state = {"status": "completed", "input": state_input, "output": out,
                     "title": self.body(5, 60), "metadata": meta, "time": {"start": start, "end": end}}
        return {"type": "tool", "callID": call, "tool": name, "state": state, "metadata": native}

    def assistant(self, parent, kind="plain"):
        r = self.rng
        ms = self.tick(200, 2_000)
        done = ms + r.randint(500, 60_000)
        tokens = self.tokens()
        data = {"role": "assistant", "time": {"created": ms}, "parentID": parent,
                "modelID": "claude-opus-5-5", "providerID": "anthropic", "mode": "example-agent",
                "agent": "example-agent", "path": {"cwd": PROJECT_DIR, "root": PROJECT_DIR}, "cost": 0,
                "tokens": tokens, "variant": "max"}
        if kind in ("summary", "summary-unfinished"):
            data.update(mode="compaction", agent="compaction", summary=True)
        if kind != "summary-unfinished":
            data["time"]["completed"] = done
            data["finish"] = "stop" if kind == "summary" else r.choice(
                ["tool-calls"] * 12 + ["stop"])
        if kind == "plain" and r.random() < 0.02:
            data["error"] = {"name": "MessageAbortedError", "data": {"message": self.body(10, 80)}}
        mid = self.add_message(ms, done if "completed" in data["time"] else ms, data)
        at = ms
        self.add_part(mid, at, {"type": "step-start"})
        if kind in ("summary", "summary-unfinished"):
            self.add_part(mid, at, {"type": "text", "text": self.body(2000, 6000),
                                    "time": {"start": at, "end": done}})
        else:
            if r.random() < 0.55:
                signature = base64.b64encode(r.randbytes(300)).decode()
                self.add_part(mid, at, {"type": "reasoning", "text": self.body(300, 3000),
                                        "metadata": {"anthropic": {"signature": signature}},
                                        "time": {"start": at, "end": at + r.randint(100, 9_000)}})
            if r.random() < 0.12:
                self.add_part(mid, at, {"type": "text", "text": self.body(200, 2000),
                                        "time": {"start": at, "end": at + r.randint(100, 9_000)}})
            if r.random() < 0.97:
                name = r.choices(TOOL_NAMES, TOOL_WEIGHTS)[0]
                self.add_part(mid, at, self.tool(name, at, done))
        self.add_part(mid, done, {"type": "step-finish", "reason": data.get("finish", "unknown"),
                                  "cost": 0, "tokens": tokens})
        return mid

    def build(self):
        """Fill `messages` and `parts`. With `special`, the session also holds one
        finished compaction pair (kept as one compaction row), one unfinished pair (no
        completion time: dropped by the conversion), user messages with an extra
        synthetic text part (converted into two rows), user messages of synthetic text
        only, and a few file attachments, one inline and one by path."""
        r = self.rng
        marks = {}
        if self.special and self.count >= 200:
            marks = {self.count // 3: "compaction", (2 * self.count) // 3: "compaction-unfinished"}
        parent = self.user()
        while len(self.messages) < self.count:
            left = self.count - len(self.messages)
            mark = next((kind for at, kind in marks.items() if len(self.messages) >= at), None)
            if mark and left >= 2:
                del marks[next(at for at, kind in marks.items() if kind == mark)]
                compaction = self.user("compaction")
                self.assistant(compaction, "summary" if mark == "compaction" else "summary-unfinished")
                continue
            if r.random() < 0.09:
                kind = "plain"
                if self.special:
                    roll = r.random()
                    kind = ("synthetic-extra" if roll < 0.08 else "synthetic-only" if roll < 0.11
                            else "data-file" if roll < 0.12 else "path-file" if roll < 0.13 else "plain")
                parent = self.user(kind)
            else:
                self.assistant(parent)
        return self


def create_database(path):
    db = sqlite3.connect(path)
    db.executescript("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;")
    db.executescript((HERE / "schema.sql").read_text())
    db.executemany('INSERT INTO "migration" (id, time_completed) VALUES (?, ?)',
                   [(name, T0) for name in APPLIED_MIGRATIONS])
    db.execute("INSERT INTO project (id, worktree, vcs, name, time_created, time_updated, sandboxes) "
               "VALUES (?, ?, 'git', 'synthetic', ?, ?, '[]')", (PROJECT_ID, PROJECT_DIR, T0, T0))
    # The credential tables are filled so the preparation step has something to empty.
    db.execute("INSERT INTO account VALUES ('acc_1', 'a@example.invalid', 'https://example.invalid', "
               "'x', 'y', NULL, ?, ?)", (T0, T0))
    db.execute("INSERT INTO account_state (id, active_account_id) VALUES (1, 'acc_1')")
    db.execute("INSERT INTO credential (id, label, value, time_created, time_updated) "
               "VALUES ('cred_1', 'synthetic', '{}', ?, ?)", (T0, T0))
    db.commit()
    return db


def insert_session(db, session, title):
    first = session.messages[0][2]
    last = session.messages[-1][3]
    db.execute("INSERT INTO session (id, project_id, slug, directory, title, version, time_created, "
               "time_updated) VALUES (?, ?, ?, ?, ?, '1.14.20', ?, ?)",
               (session.sid, PROJECT_ID, "slug-" + session.sid[-6:], PROJECT_DIR, title, first, last))
    db.executemany("INSERT INTO message VALUES (?, ?, ?, ?, ?)", session.messages)
    db.executemany("INSERT INTO part VALUES (?, ?, ?, ?, ?, ?)", session.parts)
    db.execute("INSERT INTO event_sequence (aggregate_id, seq) VALUES (?, ?)",
               (session.sid, len(session.messages)))


def generate(path, messages, small_sessions, small_size, events, seed):
    """Write an OpenCode 1 database: one main session of `messages` messages, then
    `small_sessions` sessions of `small_size` messages, and `events` rows in `event`."""
    started = time.monotonic()
    rng = random.Random(seed)
    ids, text = Ids(rng), Text(rng)
    db = create_database(path)
    main_sid = ids.make("ses", T0, descending=True)
    sizes = {"main": 0}
    chunk = 20_000
    main = Session(rng, ids, text, main_sid, messages, T0).build()
    insert_session(db, main, "the session to move")
    sizes["main"] = sum(len(m[4]) for m in main.messages) + sum(len(p[5]) for p in main.parts)
    main_parts = len(main.parts)
    del main
    db.execute("INSERT INTO todo VALUES (?, 'synthetic todo', 'pending', 'high', 0, ?, ?)",
               (main_sid, T0, T0))
    db.commit()
    small_bytes = 0
    for index in range(small_sessions):
        start = T0 - (index + 1) * 3_600_000
        sid = ids.make("ses", start, descending=True)
        small = Session(rng, ids, text, sid, small_size, start, scale=0.1, special=False).build()
        insert_session(db, small, f"background session {index}")
        small_bytes += sum(len(m[4]) for m in small.messages) + sum(len(p[5]) for p in small.parts)
        if index % 500 == 499:
            db.commit()
    db.commit()
    aggregates = [row[0] for row in db.execute("SELECT aggregate_id FROM event_sequence")]
    for offset in range(0, events, chunk):
        rows = []
        for n in range(offset, min(events, offset + chunk)):
            aggregate = aggregates[n % len(aggregates)]
            rows.append(("evt_" + secrets.token_hex(13), aggregate, n // len(aggregates),
                         "session.updated.1", json.dumps({"id": aggregate, "n": n, "pad": "x" * 60}),
                         T0 + n))
        db.executemany("INSERT INTO event (id, aggregate_id, seq, type, data, created) "
                       "VALUES (?, ?, ?, ?, ?, ?)", rows)
    db.commit()
    db.execute("ANALYZE")
    db.commit()
    db.close()
    counts = table_counts(path, ("session", "message", "part", "event", "event_sequence", "todo"))
    emit("generated", path=str(path), session=main_sid, main_messages=messages,
         main_parts=main_parts, main_json_bytes=sizes["main"],
         main_json_bytes_per_message=round(sizes["main"] / max(1, messages)),
         small_sessions=small_sessions, small_size=small_size, small_json_bytes=small_bytes,
         rows=counts, file_bytes=path.stat().st_size, seconds=round(time.monotonic() - started, 1))
    return main_sid


def table_counts(path, tables):
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return {table: db.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0] for table in tables}
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Working copy


def prepare(source, target, session=None, prune=False, empty_events=False):
    """Copy `source` to `target` as OpenCode's move script does (SQLite backup, empty
    credential tables, no `migration.v1-v2` entry), optionally deleting every other
    session first (`prune`) and emptying `event` (`empty_events`). Each step is timed."""
    steps = {}
    started = time.monotonic()
    target.parent.mkdir(parents=True, exist_ok=True)
    src = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    copy = sqlite3.connect(target)
    src.backup(copy)
    src.close()
    steps["backup"] = round(time.monotonic() - started, 2)
    mark = time.monotonic()
    for table in CREDENTIAL_TABLES:
        copy.execute(f'DELETE FROM "{table}"')
    copy.execute("DELETE FROM kv WHERE key = ?", (MIGRATION_KEY,))
    copy.commit()
    steps["clean"] = round(time.monotonic() - mark, 2)
    deleted = {}
    if prune:
        mark = time.monotonic()
        # Every OpenCode 1 table that holds a session's own rows. The conversion reads
        # only `session`, `message` and `part`; `todo` and `session_share` are cleared
        # too so no trace of another session is left. The event tables are left alone
        # here, so this variant alone shows what the other sessions cost.
        for table, column in (("part", "session_id"), ("message", "session_id"),
                              ("todo", "session_id"), ("session_share", "session_id"),
                              ("session", "id")):
            cursor = copy.execute(f'DELETE FROM "{table}" WHERE "{column}" != ?', (session,))
            deleted[table] = cursor.rowcount
        copy.commit()
        steps["prune"] = round(time.monotonic() - mark, 2)
    if empty_events:
        mark = time.monotonic()
        # The conversion empties `event` itself, in one transaction, before it converts
        # anything; emptying it here moves that cost out of the server.
        deleted["event (all)"] = copy.execute("DELETE FROM event").rowcount
        if prune:
            deleted["event_sequence"] = copy.execute(
                "DELETE FROM event_sequence WHERE aggregate_id != ?", (session,)).rowcount
        copy.commit()
        steps["empty_events"] = round(time.monotonic() - mark, 2)
    mark = time.monotonic()
    check = copy.execute("PRAGMA integrity_check").fetchone()[0]
    steps["integrity_check"] = round(time.monotonic() - mark, 2)
    copy.close()
    if check != "ok":
        raise SystemExit(f"integrity check failed: {check}")
    emit("prepared", target=str(target), prune=prune, empty_events=empty_events, deleted=deleted,
         seconds=steps, file_bytes=target.stat().st_size,
         rows=table_counts(target, ("session", "message", "part", "event", "event_sequence")))


# ---------------------------------------------------------------------------
# Private OpenCode 2.2.3 server


def proc_status(pid):
    try:
        lines = Path(f"/proc/{pid}/status").read_text().splitlines()
    except (FileNotFoundError, ProcessLookupError):
        return {}
    return {line.split(":")[0]: int(line.split()[1]) * 1024
            for line in lines if line.startswith(("VmRSS:", "VmHWM:"))}


def descendants(pid):
    """Pids whose parent chain reaches `pid` (the server may start helpers)."""
    parents = {}
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
                parents[int(entry.name)] = int(fields[1])
            except (OSError, IndexError, ValueError):
                continue
    found, frontier = set(), {pid}
    while frontier:
        frontier = {child for child, parent in parents.items() if parent in frontier} - found
        found |= frontier
    return found


def cgroup_memory():
    result = {}
    base = Path("/sys/fs/cgroup")
    for name in ("memory.max", "memory.peak", "memory.current"):
        if (base / name).exists():
            result[name] = (base / name).read_text().strip()
    events = base / "memory.events"
    if events.exists():
        result["memory.events"] = dict(line.split() for line in events.read_text().splitlines())
    return result


class Server:
    """One OpenCode 2.2.3 server on the working copy, with a private home, config and
    data folder, loopback only, a random password, no project config, no plugins and no
    providers (as probes/opencode-import-size does). `OPENCODE_DB` points it at the
    working copy (packages/cli/src/database-path.ts). Only the recorded child pid is
    ever signalled."""

    def __init__(self, binary, root, database):
        self.binary, self.root, self.database = str(binary), root, database
        self.password = secrets.token_hex(24)
        self.auth = "Basic " + base64.b64encode(("opencode:" + self.password).encode()).decode()
        self.port = None
        self.proc = None
        self.hwm = 0
        self.rss_peak = 0
        self.tree_peak = 0
        self.wal_peak = 0
        self.done = threading.Event()

    def start(self):
        for name in ("home", "config", "data", "state", "cache", "tmp", "work"):
            (self.root / name).mkdir(mode=0o700, parents=True, exist_ok=True)
        env = {key: value for key, value in os.environ.items()
               if not key.startswith(("OPENCODE_", "SUBC_", "THALAMUS_", "CLAUSTRUM_"))
               and key not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY", "GIT_DIR", "GIT_WORK_TREE")}
        for key, folder in (("HOME", "home"), ("XDG_CONFIG_HOME", "config"), ("XDG_DATA_HOME", "data"),
                            ("XDG_STATE_HOME", "state"), ("XDG_CACHE_HOME", "cache"), ("TMPDIR", "tmp")):
            env[key] = str(self.root / folder)
        (self.root / "opencode.json").write_text(json.dumps({
            "$schema": "https://opencode.ai/config.json", "enabled_providers": [], "plugin": []}))
        env.update(OPENCODE_PASSWORD=self.password, OPENCODE_SERVER_PASSWORD=self.password,
                   SHELL="/bin/sh", OPENCODE_DB=str(self.database),
                   OPENCODE_CONFIG=str(self.root / "opencode.json"),
                   OPENCODE_DISABLE_AUTOUPDATE="true", OPENCODE_DISABLE_PROJECT_CONFIG="true",
                   OPENCODE_DISABLE_EXTERNAL_SKILLS="true", OPENCODE_DISABLE_MODELS_FETCH="true")
        subprocess.run(["git", "init", "-q", str(self.root / "work")], env=env, check=True)
        self.logpath = self.root / "server.log"
        self.log = self.logpath.open("ab")
        command = [self.binary, "serve", "--hostname", "127.0.0.1", "--port", "0", "--print-logs"]
        self.started = time.monotonic()
        self.proc = subprocess.Popen(command, cwd=self.root / "work", env=env, stdin=subprocess.DEVNULL,
                                     stdout=self.log, stderr=self.log)
        self.sampler = threading.Thread(target=self.sample, daemon=True)
        self.sampler.start()
        emit("server_start", command=command, pid=self.proc.pid, database=str(self.database))

    def elapsed(self):
        return round(time.monotonic() - self.started, 3)

    def sample(self):
        tick = 0
        while not self.done.wait(0.02):
            status = proc_status(self.proc.pid)
            self.hwm = max(self.hwm, status.get("VmHWM", 0))
            self.rss_peak = max(self.rss_peak, status.get("VmRSS", 0))
            tick += 1
            if tick % 50 == 0:
                wal = Path(str(self.database) + "-wal")
                try:
                    self.wal_peak = max(self.wal_peak, wal.stat().st_size)
                except OSError:
                    pass
                tree = sum(proc_status(pid).get("VmRSS", 0) for pid in descendants(self.proc.pid))
                self.tree_peak = max(self.tree_peak, tree + status.get("VmRSS", 0))

    def find_port(self, deadline):
        while time.monotonic() < deadline:
            found = re.findall(r"127\.0\.0\.1:(\d+)", self.logpath.read_text(errors="replace"))
            if found:
                self.port = int(found[-1])
                return True
            if self.proc.poll() is not None:
                return False
            time.sleep(0.05)
        return False

    def get(self, path, timeout=3600):
        request = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}",
                                         headers={"Authorization": self.auth})
        began = time.monotonic()
        try:
            with urllib.request.urlopen(request, timeout=timeout) as reply:
                status, raw = reply.status, reply.read()
        except urllib.error.HTTPError as error:
            status, raw = error.code, error.read()
        except OSError as error:
            return None, f"{type(error).__name__}: {error}", round(time.monotonic() - began, 3)
        try:
            value = json.loads(raw)
        except ValueError:
            value = raw[:400].decode(errors="replace")
        return status, value, round(time.monotonic() - began, 3)

    def stop(self):
        if self.proc is None:
            return None
        self.hwm = max(self.hwm, proc_status(self.proc.pid).get("VmHWM", 0))
        if self.proc.poll() is None:
            # Our own child, by its recorded pid only; never a name or a group.
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=30)
        self.done.set()
        self.sampler.join()
        self.log.close()
        code = self.proc.returncode
        self.proc = None
        return code


def file_sizes(database):
    return {suffix or "db": (Path(str(database) + suffix).stat().st_size
                             if Path(str(database) + suffix).exists() else None)
            for suffix in ("", "-wal", "-shm")}


def unwrap(value):
    if isinstance(value, dict) and isinstance(value.get("data"), dict):
        return value["data"]
    return value


def convert(binary, root, database, session, deadline_s):
    """Start a server on `database`, wait until OpenCode reports the conversion
    finished (GET /api/experimental/migration/v1 answers status "completed", backed by
    the kv entry), stop the server, and report times, memory, sizes and log lines."""
    before = file_sizes(database)
    cgroup_before = cgroup_memory()
    server = Server(binary, root, database)
    server.start()
    timeline, result = [], {}
    session_seen = {}

    def poll_session():
        # What the existing move script waits for: the session answering over the API.
        while not server.done.is_set() and "status" not in session_seen:
            status, value, took = server.get(f"/api/session/{session}", timeout=3600)
            if status == 200:
                session_seen.update(status=200, at=server.elapsed(), request_seconds=took)
                return
            time.sleep(1)

    try:
        deadline = time.monotonic() + deadline_s
        # OpenCode starts the conversion before it opens its port, and the first
        # session's read and transform run without yielding, so the port can take minutes
        # to appear on a large session: wait for it as long as for the conversion.
        if not server.find_port(deadline):
            result["failure"] = (f"the server exited with {server.proc.returncode} before printing its port"
                                 if server.proc.poll() is not None
                                 else f"no port within {deadline_s} s")
        else:
            result["port_printed_at"] = server.elapsed()
            while time.monotonic() < deadline and server.proc.poll() is None:
                status, value, took = server.get("/api/info", timeout=30)
                if status == 200:
                    result["first_answer"] = {"path": "/api/info", "at": server.elapsed(),
                                              "request_seconds": took}
                    break
                time.sleep(0.05)
            watcher = threading.Thread(target=poll_session, daemon=True)
            watcher.start()
            last, slowest = None, 0.0
            while True:
                if server.proc.poll() is not None:
                    result["failure"] = f"the server exited with {server.proc.returncode}"
                    break
                if time.monotonic() > deadline:
                    result["failure"] = f"no completion within {deadline_s} s"
                    break
                status, value, took = server.get("/api/experimental/migration/v1", timeout=3600)
                slowest = max(slowest, took)
                state = unwrap(value)
                label = json.dumps(state, sort_keys=True) if status == 200 else f"{status} {value}"
                if label != last:
                    timeline.append({"at": server.elapsed(), "request_seconds": took, "status": label[:400]})
                    last = label
                if status == 200 and isinstance(state, dict) and state.get("status") in ("completed", "error"):
                    result["finished"] = {"status": state.get("status"), "at": server.elapsed(),
                                          "error": state.get("error")}
                    break
                time.sleep(0.5)
            result["slowest_status_request_seconds"] = slowest
            watcher.join(timeout=5)
            time.sleep(1)
    finally:
        returncode = server.stop()
    after = file_sizes(database)
    db = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        marker = db.execute("SELECT value FROM kv WHERE key = ?", (MIGRATION_KEY,)).fetchone()
    finally:
        db.close()
    log = server.logpath.read_text(errors="replace")
    lines = log.splitlines()
    notable = [line for line in lines
               if re.search(r"\b(ERROR|WARN|error|fatal|panic|exception|Killed|heap)\b", line, re.I)]
    skipped = [line for line in lines if "Skipped V1 migration row" in line]
    with gzip.open(server.logpath.with_suffix(".log.gz"), "wt") as out:
        out.write(log)
    # The per-request lines are many and say nothing about the conversion.
    quiet = [line for line in lines if "Sent HTTP response" not in line]
    excerpt = quiet if len(quiet) <= 80 else quiet[:60] + ["..."] + quiet[-20:]
    emit("converted", database=str(database), returncode=returncode, **result,
         session_answered=session_seen, timeline=timeline,
         server_vmhwm_bytes=server.hwm, server_rss_peak_bytes=server.rss_peak,
         process_tree_rss_peak_bytes=server.tree_peak, wal_peak_bytes=server.wal_peak,
         size_before=before, size_after=after, marker=marker[0] if marker else None,
         cgroup_before=cgroup_before, cgroup_after=cgroup_memory(),
         log_lines=len(lines), log_bytes=len(log), skipped_row_warnings=len(skipped),
         notable_log_lines=notable[:200], notable_log_line_count=len(notable),
         log_excerpt=excerpt)
    return result.get("finished", {}).get("status") == "completed"


# ---------------------------------------------------------------------------
# A model of OpenCode 2.2.3's conversion of one session, written from
# packages/core/src/database/v1-migration.bun.ts (transformSession and helpers).
# It covers what the generator produces: no subtask, agent, patch or snapshot parts.

RENAMED_TOOLS = {"bash": "shell", "task": "subagent", "apply_patch": "patch"}
PATH_TOOLS = ["read", "edit", "write"]
REMOVED_TOOLS = ["todowrite"]
FINISHES = ("stop", "length", "tool-calls", "content-filter", "error", "unknown")
ERROR_TYPES = {"ProviderAuthError": "provider.auth", "ContentFilterError": "provider.content-filter",
               "ContextOverflowError": "provider.invalid-request",
               "StructuredOutputError": "provider.invalid-output",
               "MessageOutputLengthError": "provider.invalid-output", "MessageAbortedError": "aborted",
               "APIError": "provider.error"}


def synthetic_id(source, used):
    prefix = source[:16]
    salt = 0
    while True:
        seed = f"v1-synthetic:{source}" + (f":{salt}" if salt else "")
        value = int(hashlib.sha256(seed.encode()).hexdigest(), 16)
        suffix = ""
        while len(suffix) < 14:
            suffix = BASE62[value % 62] + suffix
            value //= 62
        candidate = prefix + suffix
        salt += 1
        if candidate in used:
            continue
        used.add(candidate)
        return candidate


def tool_notice(called):
    names = lambda items: ", ".join(f"`{name}`" for name in items)
    renamed = [name for name in RENAMED_TOOLS if name in called]
    paths = [name for name in PATH_TOOLS if name in called]
    removed = [name for name in REMOVED_TOOLS if name in called]
    parts = []
    if len(renamed) == 1:
        parts.append(f"The `{renamed[0]}` tool is now `{RENAMED_TOOLS[renamed[0]]}` and must be called by that name.")
    elif renamed:
        parts.append("The following tools were renamed and must be called by their new names: "
                     + "; ".join(f"`{n}` is now `{RENAMED_TOOLS[n]}`" for n in renamed) + ".")
    if "task" in called:
        parts.append("The `subagent` tool takes `agent` instead of `subagent_type` and `sessionID` instead of `task_id`.")
    if len(paths) == 1:
        parts.append(f"The `{paths[0]}` tool now takes `path` instead of `filePath`.")
    elif paths:
        parts.append(f"The following tools now take `path` instead of `filePath`: {names(paths)}.")
    if "skill" in called:
        parts.append("The `skill` tool now takes `id` instead of `name`.")
    if len(removed) == 1:
        parts.append(f"The `{removed[0]}` tool is no longer available by default. Only call it if it is in your tool list.")
    elif removed:
        parts.append("The following tools are no longer available by default. Only call them if they "
                     f"are in your tool list: {names(removed)}.")
    if not parts:
        return None
    return "\n\n".join(["The available tools have changed.", *parts])


def migrate_tool(part, fallback):
    base = {"type": "tool", "id": part["callID"], "name": part["tool"]}
    if part.get("metadata"):
        base["native"] = part["metadata"]
    state = part["state"]
    if state["status"] == "completed":
        content = ([{"type": "text", "text": "[Old tool result content cleared]"}]
                   if state["time"].get("compacted") is not None
                   else [{"type": "text", "text": state["output"]}])
        return {**base, "state": {"status": "completed", "input": state["input"], "content": content,
                                  "metadata": state["metadata"]},
                "time": {"created": state["time"]["start"], "completed": state["time"]["end"]}}
    if state["status"] == "error":
        out = {"status": "error", "input": state["input"],
               "error": {"type": "tool.execution", "message": state["error"]}}
        if isinstance((state.get("metadata") or {}).get("output"), str):
            out["content"] = [{"type": "text", "text": state["metadata"]["output"]}]
        if state.get("metadata"):
            out["metadata"] = state["metadata"]
        return {**base, "state": out,
                "time": {"created": state["time"]["start"], "completed": state["time"]["end"]}}
    raise ValueError("the generator writes only completed and error tool states")


def expected_rows(messages, parts_by_message):
    """Yield the session_message rows (as dicts) OpenCode 2.2.3 should write, in seq
    order, then the session totals. `messages` are source rows; `parts_by_message` maps
    a message id to its source part rows."""
    decoded = sorted(((row, json.loads(row[4])) for row in messages), key=lambda item: (item[0][2], item[0][0]))
    owned = {mid: [json.loads(p[5]) for p in sorted(rows, key=lambda p: p[0])]
             for mid, rows in parts_by_message.items()}
    used = {row[0] for row in messages}
    index_of = {row[0]: i for i, (row, _) in enumerate(decoded)}
    summary_for = {}
    for row, value in decoded:
        if value["role"] == "assistant" and value.get("summary") is True:
            summary_for.setdefault(value["parentID"], (row, value))
    paired = set()
    out = []
    for position, (row, value) in enumerate(decoded):
        mid, sid, created, updated = row[0], row[1], row[2], row[3]
        mine = owned.get(mid, [])
        if mid in paired:
            continue

        def make(id_, type_, data, time_updated=updated):
            return {"id": id_, "session_id": sid, "type": type_, "time_created": created,
                    "time_updated": time_updated, "data": data}

        if value["role"] == "user":
            compaction = next((p for p in mine if p["type"] == "compaction"), None)
            if compaction:
                pair = summary_for.get(mid)
                if pair is None:
                    continue
                paired.add(pair[0][0])
                if pair[1].get("error") or pair[1]["time"].get("completed") is None:
                    continue
                summary = "\n\n".join(p["text"] for p in owned.get(pair[0][0], [])
                                      if p["type"] == "text" and p["text"])
                tail = []
                if compaction.get("tail_start_id") in index_of:
                    tail = decoded[index_of[compaction["tail_start_id"]]:position]
                recent = []
                for trow, tvalue in tail:
                    tparts = owned.get(trow[0], [])
                    if tvalue["role"] == "user":
                        recent.append("[User]: " + "\n\n".join(
                            p["text"] for p in tparts if p["type"] == "text" and not p.get("ignored")))
                    else:
                        for p in tparts:
                            if p["type"] == "text":
                                recent.append("[Assistant]: " + p["text"])
                            elif p["type"] == "reasoning" and p["text"]:
                                recent.append("[Assistant reasoning]: " + p["text"])
                recent_text = "\n\n".join(recent)
                data = {"status": "completed", "reason": "auto" if compaction["auto"] else "manual",
                        "summary": summary, "time": {"created": created}}
                if recent_text:
                    data["metadata"] = {"recent": recent_text}
                out.append(make(mid, "compaction", data, max(updated, pair[0][3])))
                continue
            visible = [p for p in mine if p["type"] == "text" and not p.get("ignored")]
            files = [p for p in mine if p["type"] == "file"]
            ordinary = [p for p in visible if not p.get("synthetic")]
            synthetic = [p for p in visible if p.get("synthetic")]
            attachments = []
            for p in files:
                if p["url"].startswith("data:"):
                    header, payload = p["url"].split(",", 1)
                    item = {"data": payload, "mime": p["mime"], "source": {"type": "inline"}}
                    if p.get("filename"):
                        item["name"] = p["filename"]
                    attachments.append(item)
            unavailable = [f"[Attachment unavailable after migration: {p.get('filename')} ({p['mime']})]"
                           for p in files if not p["url"].startswith("data:")]
            text = "\n\n".join(
                p["text"] if p["type"] == "text" else
                f"[Attachment unavailable after migration: {p.get('filename')} ({p['mime']})]"
                for p in mine
                if (p["type"] == "text" and not p.get("ignored") and not p.get("synthetic"))
                or (p["type"] == "file" and not p["url"].startswith("data:")))
            synthetic_text = "\n\n".join(p["text"] for p in synthetic)
            if not ordinary and not unavailable and synthetic and not attachments:
                out.append(make(mid, "synthetic", {"text": synthetic_text, "time": {"created": created}}))
                continue
            data = {"text": text, "time": {"created": created}}
            if attachments:
                data["files"] = attachments
            out.append(make(mid, "user", data))
            if synthetic:
                out.append(make(synthetic_id(mid, used), "synthetic",
                                {"text": synthetic_text, "time": {"created": created}}))
            continue
        content = []
        for p in mine:
            if p["type"] == "text":
                item = {"type": "text", "text": p["text"]}
                if p.get("metadata"):
                    item["native"] = p["metadata"]
                content.append(item)
            elif p["type"] == "reasoning":
                item = {"type": "reasoning", "text": p["text"]}
                if p.get("metadata"):
                    item["native"] = p["metadata"]
                item["time"] = {"created": p["time"]["start"]}
                if p["time"].get("end") is not None:
                    item["time"]["completed"] = p["time"]["end"]
                content.append(item)
            elif p["type"] == "tool":
                content.append(migrate_tool(p, created))
        data = {"agent": value["agent"],
                "model": {"providerID": value["providerID"], "id": value["modelID"],
                          "variant": value.get("variant") or "default"},
                "content": content}
        if value.get("finish"):
            data["finish"] = value["finish"] if value["finish"] in FINISHES else "unknown"
        data["cost"] = value["cost"]
        tokens = value["tokens"]
        data["tokens"] = {"input": tokens["input"], "output": tokens["output"],
                          "reasoning": tokens["reasoning"], "cache": tokens["cache"]}
        if value.get("error"):
            error = value["error"]
            message = error["data"].get("message", error["name"])
            data["error"] = {"type": ERROR_TYPES.get(error["name"], "unknown"), "message": message}
        data["time"] = {"created": created}
        if value["time"].get("completed") is not None:
            data["time"]["completed"] = updated
        out.append(make(mid, "assistant", data))
    for seq, item in enumerate(out):
        item["seq"] = seq
    start = max((i for i, item in enumerate(out) if item["type"] == "compaction"), default=-1)
    called = {c["name"] for item in out[start + 1:] if item["type"] == "assistant"
              for c in item["data"]["content"] if c["type"] == "tool"}
    notice = tool_notice(called) if out else None
    if notice:
        last = out[-1]
        out.append({**last, "id": synthetic_id(last["id"], used), "type": "system", "seq": len(out),
                    "data": {"text": notice, "time": {"created": last["time_created"]}}})
    assistants = [value for _, value in decoded if value["role"] == "assistant"]
    totals = {"cost": sum(a["cost"] for a in assistants),
              "tokens_input": sum(a["tokens"]["input"] for a in assistants),
              "tokens_output": sum(a["tokens"]["output"] for a in assistants),
              "tokens_reasoning": sum(a["tokens"]["reasoning"] for a in assistants),
              "tokens_cache_read": sum(a["tokens"]["cache"]["read"] for a in assistants),
              "tokens_cache_write": sum(a["tokens"]["cache"]["write"] for a in assistants)}
    return out, totals


def member_paths(value, prefix=""):
    """Every member path of a JSON value, with list items written as `[]`."""
    if isinstance(value, dict):
        found = set()
        for key, item in value.items():
            found |= member_paths(item, f"{prefix}.{key}" if prefix else key)
        return found or {prefix}
    if isinstance(value, list):
        found = set()
        for item in value:
            found |= member_paths(item, prefix + "[]")
        return found or {prefix + "[]"}
    return {prefix}


def differences(expected, actual, prefix=""):
    if isinstance(expected, dict) and isinstance(actual, dict):
        found = []
        for key in sorted(set(expected) | set(actual)):
            path = f"{prefix}.{key}" if prefix else key
            if key not in actual:
                found.append(f"{path}: missing")
            elif key not in expected:
                found.append(f"{path}: unexpected")
            else:
                found += differences(expected[key], actual[key], path)
        return found
    if isinstance(expected, list) and isinstance(actual, list) and len(expected) == len(actual):
        found = []
        for i, (a, b) in enumerate(zip(expected, actual)):
            found += differences(a, b, f"{prefix}[{i}]")
        return found
    return [] if expected == actual else [f"{prefix}: expected {str(expected)[:80]!r}, got {str(actual)[:80]!r}"]


def verify(database, session, sample_size=200, seed=7):
    """Check the converted session against its source rows, which stay in the same
    file: the conversion writes `session_v2` / `session_message` beside the OpenCode 1
    tables and leaves those as they were."""
    started = time.monotonic()
    db = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    messages = db.execute("SELECT id, session_id, time_created, time_updated, data FROM message "
                          "WHERE session_id = ?", (session,)).fetchall()
    parts_by_message = {}
    part_count = 0
    for row in db.execute("SELECT id, message_id, session_id, time_created, time_updated, data FROM part "
                          "WHERE session_id = ?", (session,)):
        parts_by_message.setdefault(row[1], []).append(row)
        part_count += 1
    expected, totals = expected_rows(messages, parts_by_message)
    actual = [{"id": r[0], "session_id": r[1], "type": r[2], "seq": r[3], "time_created": r[4],
               "time_updated": r[5], "data": json.loads(r[6])}
              for r in db.execute("SELECT id, session_id, type, seq, time_created, time_updated, data "
                                  "FROM session_message WHERE session_id = ? ORDER BY seq", (session,))]
    source_ids = {row[0] for row in messages}
    actual_ids = [row["id"] for row in actual]
    source_order = [row[0] for row in sorted(messages, key=lambda r: (r[2], r[0]))]
    kept_order = [mid for mid in actual_ids if mid in source_ids]
    kept_set = set(kept_order)
    by_id = {row["id"]: row for row in actual}
    mismatches = []
    for want in expected:
        got = by_id.get(want["id"])
        if got is None:
            mismatches.append({"id": want["id"], "problem": "missing"})
        elif got != want:
            mismatches.append({"id": want["id"], "problem": differences(want, got)[:8]})
    roles = {}
    for row in messages:
        value = json.loads(row[4])
        roles[row[0]] = value["role"] + (" summary" if value.get("summary") else "")
    dropped = sorted(source_ids - set(actual_ids))
    added = [{"id": row["id"], "type": row["type"], "seq": row["seq"],
              "text_start": str(row["data"].get("text", ""))[:120]}
             for row in actual if row["id"] not in source_ids]
    # Member-by-member comparison of a fixed sample of source messages.
    rng = random.Random(seed)
    sample = rng.sample(sorted(source_ids), min(sample_size, len(source_ids)))
    source_members, converted_members, sample_equal, sample_with_row = {}, {}, 0, 0
    want_by_id = {row["id"]: row for row in expected}
    message_data = {row[0]: row[4] for row in messages}
    for mid in sample:
        for path in member_paths(json.loads(message_data[mid])):
            key = f"{roles[mid]}: message.{path}"
            source_members[key] = source_members.get(key, 0) + 1
        for part in parts_by_message.get(mid, []):
            data = json.loads(part[5])
            for path in member_paths(data):
                key = f"{roles[mid]}: part[{data['type']}].{path}"
                source_members[key] = source_members.get(key, 0) + 1
        got = by_id.get(mid)
        if got is not None:
            sample_with_row += 1
            for path in member_paths(got["data"]):
                key = f"{got['type']}: data.{path}"
                converted_members[key] = converted_members.get(key, 0) + 1
            if want_by_id.get(mid) == got:
                sample_equal += 1
    tables = {}
    for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"):
        columns = [c[1] for c in db.execute(f'PRAGMA table_info("{name}")')]
        keys = [c for c in ("session_id", "aggregate_id") if c in columns]
        if name in ("session", "session_v2"):
            keys.append("id")
        for key in keys:
            n = db.execute(f'SELECT COUNT(*) FROM "{name}" WHERE "{key}" = ?', (session,)).fetchone()[0]
            if n:
                tables[f"{name}.{key}"] = n
    all_counts = {name: db.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
                  for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    session_v2 = db.execute("SELECT * FROM session_v2 WHERE id = ?", (session,)).fetchone()
    columns = [c[1] for c in db.execute("PRAGMA table_info(session_v2)")]
    session_row = dict(zip(columns, session_v2)) if session_v2 else None
    sequence = db.execute("SELECT * FROM event_sequence WHERE aggregate_id = ?", (session,)).fetchall()
    other_sessions = db.execute("SELECT COUNT(*) FROM session_v2 WHERE id != ?", (session,)).fetchone()[0]
    db.close()
    totals_match = session_row is not None and all(session_row[k] == v for k, v in totals.items())
    emit("verified", database=str(database), session=session,
         source_messages=len(messages), source_parts=part_count,
         source_roles={kind: sum(1 for v in roles.values() if v == kind) for kind in set(roles.values())},
         converted_rows=len(actual), expected_rows=len(expected),
         converted_types={kind: sum(1 for r in actual if r["type"] == kind)
                          for kind in {r["type"] for r in actual}},
         seq_contiguous=[r["seq"] for r in actual] == list(range(len(actual))),
         source_ids_kept=len(source_ids & set(actual_ids)),
         dropped_source_ids=[{"id": mid, "role": roles[mid]} for mid in dropped[:20]],
         dropped_count=len(dropped),
         kept_rows_in_source_order=kept_order == [mid for mid in source_order if mid in kept_set],
         added_rows=added[:40], added_count=len(added),
         last_row={"id": actual[-1]["id"], "type": actual[-1]["type"], "seq": actual[-1]["seq"],
                   "time_created": actual[-1]["time_created"]} if actual else None,
         last_row_is_notice=bool(actual) and actual[-1]["type"] == "system"
         and str(actual[-1]["data"].get("text", "")).startswith("The available tools have changed."),
         model_mismatches=len(mismatches), model_mismatch_examples=mismatches[:5],
         sample_size=len(sample), sample_with_converted_row=sample_with_row,
         sample_equal_to_model=sample_equal,
         sample_source_members=dict(sorted(source_members.items())),
         sample_converted_members=dict(sorted(converted_members.items())),
         session_tables=tables, all_table_rows=dict(sorted(all_counts.items())),
         session_v2={k: v for k, v in (session_row or {}).items()
                     if k not in ("summary_diffs",)}, session_totals_match=totals_match,
         expected_totals=totals, event_sequence=sequence, other_session_v2_rows=other_sessions,
         seconds=round(time.monotonic() - started, 1))
    return not mismatches and len(actual) == len(expected)


# ---------------------------------------------------------------------------
# Driver

VARIANTS = {
    # name: (prune other sessions, empty the event table)
    "full": (False, False),
    "empty-events": (False, True),
    "pruned": (True, False),
    "pruned-empty-events": (True, True),
}


def machine():
    disk = shutil.disk_usage(os.environ.get("TMPDIR", "/tmp"))
    emit("machine", cpus=os.cpu_count(), python=sys.version.split()[0],
         meminfo=[line for line in Path("/proc/meminfo").read_text().splitlines()
                  if line.startswith(("MemTotal", "MemAvailable", "SwapTotal"))],
         cgroup=cgroup_memory(), tmp_free_bytes=disk.free,
         sqlite=sqlite3.sqlite_version)


def trial(args, root, messages, variants, small_sessions, events):
    root.mkdir(parents=True, exist_ok=False)
    source = root / "source.db"
    session = generate(source, messages, small_sessions, args.small_size, events, args.seed)
    outcomes = {}
    for name in variants:
        prune, empty_events = VARIANTS[name]
        work = root / name
        database = work / "data" / "opencode.db"
        prepare(source, database, session, prune, empty_events)
        ok = convert(args.binary, work, database, session, args.deadline)
        outcomes[name] = ok
        if ok:
            verify(database, session, args.sample)
        if not args.keep:
            for suffix in ("", "-wal", "-shm"):
                Path(str(database) + suffix).unlink(missing_ok=True)
    if not args.keep:
        source.unlink()
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="mode", required=True)
    run = sub.add_parser("run", help="generate, prepare, convert and verify")
    run.add_argument("--binary", type=Path, required=True)
    run.add_argument("--root", type=Path, required=True, help="a new folder outside the checkout")
    run.add_argument("--messages", type=int, nargs="+", required=True,
                     help="main-session sizes; each gets its own database")
    run.add_argument("--small-sessions", type=int, default=0)
    run.add_argument("--small-size", type=int, default=50)
    run.add_argument("--events", type=int, default=0)
    run.add_argument("--variants", default="full", help=",".join(VARIANTS))
    run.add_argument("--deadline", type=int, default=3600, help="seconds to wait for completion")
    run.add_argument("--sample", type=int, default=200)
    run.add_argument("--seed", type=int, default=20261115)
    run.add_argument("--bisect", type=int, default=0,
                     help="on a failure, bisect between the last completed size and the failed one "
                          "down to this many messages")
    run.add_argument("--keep", action="store_true", help="keep the databases")
    check = sub.add_parser("verify", help="verify an already converted database")
    check.add_argument("--database", type=Path, required=True)
    check.add_argument("--session", required=True)
    check.add_argument("--sample", type=int, default=200)
    args = parser.parse_args()
    if args.mode == "verify":
        sys.exit(0 if verify(args.database, args.session, args.sample) else 1)
    checkout = HERE.parent.parent
    root = args.root.resolve()
    if root == checkout or checkout in root.parents:
        sys.exit("--root must be outside the checkout")
    variants = args.variants.split(",")
    for name in variants:
        if name not in VARIANTS:
            sys.exit(f"unknown variant {name}")
    machine()
    good = 0
    for count in args.messages:
        outcomes = trial(args, root / f"n{count}", count, variants, args.small_sessions, args.events)
        emit("trial", messages=count, outcomes=outcomes)
        if all(outcomes.values()):
            good = count
            continue
        if args.bisect:
            low, high = good, count
            while high - low > args.bisect:
                middle = (low + high) // 2
                result = trial(args, root / f"bisect-{middle}", middle, ["full"], 0, 0)
                emit("bisect", messages=middle, outcomes=result)
                low, high = (middle, high) if all(result.values()) else (low, middle)
            emit("boundary", completed=low, failed=high)
        break


if __name__ == "__main__":
    main()
