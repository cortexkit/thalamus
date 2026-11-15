#!/usr/bin/env python3
"""Rehearse placing a large session's rows into a RUNNING OpenCode 2.2.3 server.

Synthetic data only. Run on a Linux build-server job; every file goes under --root,
which must be outside the checkout (use the job's $TMPDIR). Two parts:

  --part functional   listing/paging/turn after a copy, the hand-written marker against a
                      server-run compaction, attachments and instruction tables, session
                      location columns, a left-out last row, an interrupted copy, and the
                      session-row-first order with foreign keys on.
  --part load         the copy at 30,000 and 123,000 messages while another session takes
                      turns continuously, at 1,000 and 5,000 rows per transaction, with and
                      without a 50 ms pause between transactions.

Output is one JSON object per line on stdout; see README.md for what each kind means.
"""

import argparse
import json
import os
from pathlib import Path
import random
import re
import secrets
import shutil
import sqlite3
import string
import struct
import subprocess
import sys
import threading
import time
import zlib

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from harness import Server, emit, provider_config, readonly, rss, schema, session_rows  # noqa: E402
from standin import StandIn  # noqa: E402

BODY_BYTES = 8000
MARKER_MODEL = {"id": "standin-model", "providerID": "standin", "variant": "high"}
SUMMARY_TEXT = "SUMMARY_MARKER text: the hand-written summary of everything before the cut."
# Log lines worth quoting: anything the server logs at warning level or above, and any
# SQLite busy/locked/constraint text wherever it appears.
TROUBLE = re.compile(r"level=(ERROR|WARN|FATAL)|SQLITE_BUSY|SQLITE_LOCKED|database is locked|"
                     r"UNIQUE constraint|FOREIGN KEY constraint|constraint failed", re.I)


def now_ms():
    return int(time.time() * 1000)


def suffix():
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(14))


# --- source: the shapes OpenCode itself stores ------------------------------------------

def import_templates(server):
    """Import two handwritten messages and read back the rows OpenCode stored for them.

    Generated rows are clones of these stored rows, so they are in the store's own format
    rather than one this probe assumes.
    """
    created = server.call("POST", "/api/session", {"title": "template"})["data"]
    info = dict(created, id="ses_" + secrets.token_hex(13), title="handwritten template")
    stamp = now_ms() - 10_000
    messages = [
        {"id": "msg_" + secrets.token_hex(16), "type": "user", "text": "Synthetic user text",
         "time": {"created": stamp}},
        {"id": "msg_" + secrets.token_hex(16), "type": "assistant", "agent": "build",
         "model": {"id": "standin-model", "providerID": "standin", "variant": "default"},
         "time": {"created": stamp + 1, "completed": stamp + 2},
         "content": [{"type": "tool", "id": "call_synthetic", "name": "bash", "executed": False,
                      "state": {"status": "completed", "input": {"command": "not executed"},
                                "content": [{"type": "text", "text": "Synthetic tool result"}],
                                "metadata": {"truncated": False}},
                      "time": {"created": stamp + 1, "ran": stamp + 1, "completed": stamp + 2}}],
         "finish": "tool-calls", "rawFinish": "tool_calls", "cost": 0,
         "tokens": {"input": 1, "output": 1, "reasoning": 0, "cache": {"read": 0, "write": 0}}}]
    server.call("POST", "/api/experimental/session/import",
                {"info": info, "messages": messages, "location": {"directory": str(server.work)}})
    with readonly(server.db()) as connection:
        rows = {r["type"]: dict(r) for r in connection.execute(
            "SELECT * FROM session_message WHERE session_id=? ORDER BY seq", (info["id"],))}
        session = dict(connection.execute("SELECT * FROM session_v2 WHERE id=?",
                                          (info["id"],)).fetchone())
    emit("templates", user=rows["user"], assistant=rows["assistant"], session_row=session)
    return {"user": json.loads(rows["user"]["data"]),
            "assistant": json.loads(rows["assistant"]["data"]), "session": session}


def make_rows(path, ddl, templates, count, label):
    """Write `count` messages of one synthetic session into a standalone source database.

    Messages alternate user / assistant; every assistant message carries one completed
    tool call with its result, like the import fixture. Each user text and tool result
    starts with `ROW <n>`, so the stand-in model can show which rows a request held.
    Ids are `msg_00<10 hex digits of n><14 random>`: ascending, and below the ids the
    server mints today, like a converted older session's. Times are in the past and
    10 ms apart.
    """
    if path.exists():
        path.unlink()
    sid = "ses_src" + secrets.token_hex(11)
    tail = suffix()
    base = now_ms() - count * 10 - 3_600_000
    started = time.monotonic()
    connection = sqlite3.connect(path)
    connection.execute(ddl)
    connection.execute("PRAGMA journal_mode=OFF")
    connection.execute("PRAGMA synchronous=OFF")
    ids = []
    batch = []
    for index in range(count):
        created = base + index * 10
        mid = f"msg_00{index:010x}{tail}"
        ids.append(mid)
        if index % 2 == 0:
            kind, data = "user", dict(templates["user"])
            data["time"] = {"created": created}
            head = f"ROW {index} user text "
            data["text"] = head + "u" * (BODY_BYTES - len(head))
        else:
            kind, data = "assistant", json.loads(json.dumps(templates["assistant"]))
            data["time"] = {"created": created, "completed": created + 2}
            tool = data["content"][0]
            tool["id"] = f"call_{tail}{index:08d}"
            tool["time"] = {"created": created, "ran": created + 1, "completed": created + 2}
            head = f"ROW {index} tool result "
            tool["state"]["content"][0]["text"] = head + "t" * (BODY_BYTES - len(head))
        batch.append((mid, sid, kind, index, created, created,
                      json.dumps(data, separators=(",", ":"))))
        if len(batch) == 5000:
            connection.executemany("INSERT INTO session_message VALUES (?,?,?,?,?,?,?)", batch)
            batch = []
    if batch:
        connection.executemany("INSERT INTO session_message VALUES (?,?,?,?,?,?,?)", batch)
    connection.commit()
    connection.close()
    emit("source_rows", label=label, path=str(path), count=count, session=sid,
         first_id=ids[0], last_id=ids[-1], bytes=path.stat().st_size,
         seconds=round(time.monotonic() - started, 2))
    return {"path": path, "sid": sid, "ids": ids, "count": count, "tail": tail}


# --- the PNG used for the attachment session --------------------------------------------

def png(width, height, seed=7):
    """A valid noise PNG, large enough that the server cannot treat it as a tiny inline file."""
    rng = random.Random(seed)
    raw = b"".join(b"\x00" + bytes(rng.getrandbits(8) for _ in range(width * 3))
                   for _ in range(height))

    def chunk(kind, data):
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 1)) + chunk(b"IEND", b""))


# --- destination ------------------------------------------------------------------------

class Destination:
    """A running private server that already holds another session with a finished turn."""

    def __init__(self, binary, root, standin):
        self.server = Server(binary, root, provider_config(standin.port))
        self.standin = standin

    def start(self):
        server = self.server.start()
        self.other = server.create_session("destination's own session")
        server.turn(self.other, "OTHER_SESSION first turn")
        self.db = server.db()
        with readonly(self.db) as connection:
            self.project = connection.execute("SELECT id FROM project").fetchone()[0]
            self.ddl = connection.execute(
                "SELECT sql FROM sqlite_master WHERE name='session_message'").fetchone()[0]
        emit("destination", root=str(server.root), db=str(self.db), project=self.project,
             other_session=self.other, work=str(server.work))
        return self

    def session_row(self, templates, sid, title, **overrides):
        row = dict(templates["session"])
        stamp = now_ms()
        row.update(id=sid, project_id=self.project, directory=str(self.server.work), path="",
                   workspace_id=None, title=title, slug="moved-" + sid[-6:],
                   time_created=stamp, time_updated=stamp, time_busy=None, time_idle=None,
                   idle_outcome=None, time_compacting=None)
        row.update(overrides)
        return row

    def copy(self, source, templates, *, batch=1000, pause=0.0, marker=None,
             order="session-last", foreign_keys=False, omit_last=False, event_seq_offset=0,
             overrides=None, extra_rows=None, kill_after=None, hold_after=None, label="copy",
             sid=None, on_hold=None, plan_extra=None):
        """Run the writer as a second process and return what it reported."""
        sid = sid or "ses_mv" + secrets.token_hex(12)
        work = self.server.root.parent / "plans"
        work.mkdir(exist_ok=True)
        plan = {"dest_db": str(self.db), "source_db": str(source["path"]),
                "source_session": source["sid"], "session_id": sid, "batch": batch,
                "pause_s": pause, "order": order, "foreign_keys": foreign_keys,
                "omit_last": omit_last, "event_seq_offset": event_seq_offset,
                "session_row": self.session_row(templates, sid, label, **(overrides or {})),
                "extra_rows": extra_rows or {}, **(plan_extra or {})}
        if marker:
            plan["marker"] = {"position": marker, "checkpoint": 1, "model": MARKER_MODEL,
                              "summary": SUMMARY_TEXT, "id": marker_id(source, marker, omit_last)}
        if hold_after is not None:
            plan["hold_after_batches"] = hold_after
            plan["hold_file"] = str(work / f"{sid}.go")
        plan_path = work / f"{sid}.json"
        plan_path.write_text(json.dumps(plan))
        emit("copy_start", label=label, session=sid, batch=batch, pause_s=pause, order=order,
             marker=marker, foreign_keys=foreign_keys, omit_last=omit_last,
             overrides=overrides, kill_after=kill_after)
        proc = subprocess.Popen([sys.executable, "-B", str(HERE / "writer.py"), str(plan_path)],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        records, batches, killed = [], 0, False
        assert proc.stdout is not None
        try:
            for line in proc.stdout:
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    emit("writer_output", label=label, line=line.rstrip())
                    continue
                records.append(record)
                # The writer's own kinds get a `w_` prefix in this transcript.
                emit("w_" + record["kind"], copy=label,
                     **{k: v for k, v in record.items() if k != "kind"})
                if record["kind"] == "txn" and record["label"] == "session_message":
                    batches += 1
                    if kill_after is not None and batches == kill_after:
                        # SIGKILL our own child, by its Popen handle: an abrupt crash mid-copy.
                        proc.kill()
                        killed = True
                        break
                if record["kind"] == "holding" and on_hold is not None:
                    on_hold(sid)
                    Path(plan["hold_file"]).write_text("go")
        except BaseException:
            # This driver failed mid-copy: never leave our own child running.
            proc.kill()
            proc.wait()
            raise
        proc.wait()
        emit("copy_end", label=label, session=sid, returncode=proc.returncode, killed=killed)
        expected = expected_ids(source, marker, omit_last, plan.get("marker", {}).get("id"))
        return {"sid": sid, "records": records, "returncode": proc.returncode,
                "expected": expected, "plan": plan}


def marker_id(source, position, omit_last):
    ids = source["ids"][:-1] if omit_last else source["ids"]
    anchor = ids[-2] if position == "before-newest" else ids[-1]
    # Sorts right after its anchor message and before the next one.
    return anchor + "z"


def expected_ids(source, marker, omit_last, mid):
    ids = list(source["ids"][:-1] if omit_last else source["ids"])
    if marker == "before-newest":
        ids.insert(len(ids) - 1, mid)
    elif marker == "after-last":
        ids.append(mid)
    return ids


def summary(values):
    if not values:
        return {"n": 0}
    values = sorted(values)
    pick = lambda q: values[min(len(values) - 1, int(q * len(values)))]  # noqa: E731
    return {"n": len(values), "min": round(values[0], 4), "p50": round(pick(0.5), 4),
            "p90": round(pick(0.9), 4), "p99": round(pick(0.99), 4), "max": round(values[-1], 4)}


def listed(server, sid):
    """Walk every listing page; return whether `sid` is listed and the pages walked."""
    cursor, pages = None, 0
    while True:
        path = "/api/session?limit=100" + ("" if cursor is None else "&cursor=" + cursor)
        value = server.call("GET", path)
        pages += 1
        if any(item["id"] == sid for item in value["data"]):
            return True, pages
        cursor = (value.get("cursor") or {}).get("next")
        if not cursor or not value["data"] or pages > 50:
            return False, pages


def check_visible(dest, copy, source, sample_index=None, label="visible"):
    """Listing, ordered paging of every id, and one message read by id, without a restart."""
    server, sid = dest.server, copy["sid"]
    record, info = server.request("GET", f"/api/session/{sid}")
    is_listed, pages = listed(server, sid)
    start = time.monotonic()
    ids, page_count = server.page_all(sid) if record["http"] == 200 else ([], 0)
    seconds = round(time.monotonic() - start, 3)
    expected = copy["expected"]
    mismatch = next((i for i, (a, b) in enumerate(zip(ids, expected)) if a != b), None)
    result = {"label": label, "session": sid, "get_http": record["http"], "listed": is_listed,
              "listing_pages": pages, "paged": len(ids), "expected": len(expected),
              "pages": page_count, "paging_seconds": seconds,
              "order_and_ids_match": ids[:len(expected)] == expected,
              "first_mismatch": mismatch, "extra_after_expected": len(ids) - len(expected),
              "session_info": info.get("data") if isinstance(info, dict) else info}
    index = sample_index if sample_index is not None else source["count"] // 2 + 1
    mid = source["ids"][index]
    record, message = server.request("GET", f"/api/session/{sid}/message/{mid}")
    with sqlite3.connect(f"file:{source['path']}?mode=ro", uri=True) as connection:
        kind, data = connection.execute("SELECT type, data FROM session_message WHERE id=?",
                                        (mid,)).fetchone()
    want = dict(json.loads(data), id=mid, type=kind)
    got = message.get("data") if isinstance(message, dict) else None
    result.update(by_id=mid, by_id_http=record["http"], by_id_equal=got == want,
                  by_id_keys=sorted(got) if isinstance(got, dict) else got)
    emit("visible", **result)
    return result


def stored_after(db, sid, after_seq):
    with readonly(db) as connection:
        rows = [dict(r) for r in connection.execute(
            "SELECT id, type, seq, length(data) AS bytes FROM session_message "
            "WHERE session_id=? AND seq>? ORDER BY seq", (sid, after_seq))]
        sequence = connection.execute("SELECT seq FROM event_sequence WHERE aggregate_id=?",
                                      (sid,)).fetchone()
    return rows, sequence[0] if sequence else None


def check_turn(dest, copy, label, text="TURN_AFTER_COPY"):
    """Run one turn on a copied session and report what was stored and what the model got."""
    server, sid = dest.server, copy["sid"]
    copied_seq = next(r for r in copy["records"] if r["kind"] == "plan")["event_seq"]
    mark = dest.standin.count()
    offset = server.log_size()
    try:
        mid, answer, seconds = server.turn(sid, f"{text} {label}")
        error = None
    except AssertionError as exc:
        mid, answer, seconds, error = None, None, None, str(exc)
    requests = dest.standin.since(mark)
    stored, sequence = stored_after(dest.db, sid, copied_seq)
    rows = [d["row"] for r in requests[:1] for d in r["digest"] if d["row"] is not None]
    first = requests[0] if requests else None
    result = {"label": label, "session": sid, "prompt_id": mid, "seconds": seconds,
              "error": error, "copied_event_seq": copied_seq, "event_seq_after": sequence,
              "stored_after_copy": stored, "model_requests": len(requests),
              "request_bytes": first["bytes"] if first else None,
              "request_messages": len(first["digest"]) if first else None,
              "request_rows_in_order": rows == sorted(rows) and len(set(rows)) == len(rows),
              "request_rows_are_0_to_n": rows == list(range(len(rows))),
              "request_row_count": len(rows),
              "request_first_rows": rows[:3], "request_last_rows": rows[-3:],
              "request_digest_head": first["digest"][:4] if first else None,
              "request_digest_tail": first["digest"][-4:] if first else None,
              "log_trouble": trouble(server, offset)}
    emit("turn_check", **result)
    return result, requests


def trouble(server, offset):
    return [line for line in server.log_text(offset).splitlines() if TROUBLE.search(line)][:200]


class Load(threading.Thread):
    """Another session on the destination taking turns back to back, timing each."""

    def __init__(self, server, sid):
        super().__init__(daemon=True)
        self.server, self.sid = server, sid
        self.stop_flag = threading.Event()
        self.turns = []

    def run(self):
        number = 0
        while not self.stop_flag.is_set():
            started = time.time()
            try:
                _, _, seconds = self.server.turn(self.sid, f"LOAD turn {number}")
                self.turns.append({"start": started, "seconds": seconds, "error": None})
            except Exception as exc:  # every failure is a finding, keep going
                self.turns.append({"start": started, "seconds": time.time() - started,
                                   "error": f"{type(exc).__name__}: {exc}"[:500]})
            number += 1

    def stop(self):
        self.stop_flag.set()
        self.join(timeout=180)


def phases(turns, write_start, write_end):
    out = {}
    for name, keep in (("before", lambda t: t["start"] + t["seconds"] < write_start),
                       ("during", lambda t: t["start"] < write_end and t["start"] + t["seconds"] > write_start),
                       ("after", lambda t: t["start"] > write_end)):
        chosen = [t for t in turns if keep(t)]
        out[name] = {"turn_seconds": summary([t["seconds"] for t in chosen if not t["error"]]),
                     "errors": [t for t in chosen if t["error"]]}
    return out


# --- functional part --------------------------------------------------------------------

def table_dump(db, sid, label):
    """Every row keyed to `sid` (long text cut), plus the shared rows it points at."""
    out = {}
    with readonly(db) as connection:
        for table in ("session_v2", "session_message", "session_part", "event_sequence",
                      "event", "session_inbox", "blob_ref", "instruction_state",
                      "instruction_entry", "schedule"):
            key = {"session_v2": "id", "event_sequence": "aggregate_id",
                   "event": "aggregate_id"}.get(table, "session_id")
            rows = [dict(r) for r in connection.execute(
                f'SELECT * FROM "{table}" WHERE "{key}"=?', (sid,))]
            out[table] = [{k: (f"<{len(v)} bytes>" if isinstance(v, bytes) else
                               (v[:400] + f"...<{len(v)} chars>" if isinstance(v, str) and len(v) > 400 else v))
                           for k, v in r.items()} for r in rows]
        hashes = [r["hash"] for r in connection.execute(
            "SELECT hash FROM blob_ref WHERE session_id=?", (sid,))]
        out["blob(referenced)"] = [dict(r) for r in connection.execute(
            f"SELECT hash, mime, bytes, width, height, length(data) AS data_len, time_created "
            f"FROM blob WHERE hash IN ({','.join('?' * len(hashes))})", hashes)] if hashes else []
        for table in ("blob", "instruction_blob", "project", "project_directory", "worktree",
                      "workspace"):
            out[f"{table}(total)"] = connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
    emit("table_dump", label=label, session=sid, tables=out)
    return out


def raw_rows(db, sid):
    """Rows keyed to `sid` in every table with a session column, raw, for copying."""
    out = {}
    with readonly(db) as connection:
        for table, key in (("session_part", "session_id"), ("blob_ref", "session_id"),
                           ("instruction_state", "session_id"), ("instruction_entry", "session_id"),
                           ("session_inbox", "session_id")):
            out[table] = [dict(r) for r in connection.execute(
                f'SELECT * FROM "{table}" WHERE "{key}"=?', (sid,))]
        hashes = [r["hash"] for r in out["blob_ref"]]
        out["blob"] = [dict(r) for r in connection.execute(
            f"SELECT * FROM blob WHERE hash IN ({','.join('?' * len(hashes))})", hashes)] if hashes else []
        hashes = set()
        for state in out["instruction_state"]:
            for column in ("initial_values", "current_values"):
                hashes.update(json.loads(state[column]).values())
        out["instruction_blob"] = [dict(r) for r in connection.execute(
            f"SELECT * FROM instruction_blob WHERE hash IN ({','.join('?' * len(hashes))})",
            sorted(hashes))] if hashes else []
        session = dict(connection.execute("SELECT * FROM session_v2 WHERE id=?", (sid,)).fetchone())
        seq = connection.execute("SELECT seq FROM event_sequence WHERE aggregate_id=?",
                                 (sid,)).fetchone()[0]
    return out, session, seq


def attachment_session(server):
    """A session with image attachments of two sizes and an instruction entry."""
    sid = server.create_session("attachments and instructions")
    small = __import__("base64").b64encode(png(2, 2)).decode()
    large = __import__("base64").b64encode(png(400, 400)).decode()
    results = []
    for label, data in (("small-image", small), ("large-image", large)):
        try:
            mid, answer, seconds = server.turn(sid, f"ATTACH {label}", files=[
                {"uri": "data:image/png;base64," + data, "source": {"type": "inline"},
                 "name": f"{label}.png"}])
            results.append({"label": label, "prompt": mid, "seconds": seconds,
                            "image_base64_chars": len(data)})
        except AssertionError as exc:
            results.append({"label": label, "error": str(exc)[:800]})
    record, value = server.request("PUT", f"/api/experimental/session/{sid}/instructions/entries/probe-note",
                                   {"value": "PROBE_INSTRUCTION keep answers short"})
    results.append({"label": "instruction-entry-put", **record, "response": str(value)[:800]})
    mid, answer, seconds = server.turn(sid, "ATTACH after instruction entry")
    results.append({"label": "turn-after-instruction", "prompt": mid, "seconds": seconds})
    emit("attachment_session", session=sid, steps=results)
    table_dump(server.db(), sid, "source-attachment-session")
    emit("attachment_counts", session=sid, rows=session_rows(server.db(), sid))
    return sid


def wait_compaction(dest, sid, mid, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with readonly(dest.db) as connection:
            row = connection.execute("SELECT data FROM session_message WHERE id=?", (mid,)).fetchone()
        if row and json.loads(row[0]).get("status") in ("completed", "failed"):
            record, active = dest.server.request("GET", "/api/session/active")
            if sid not in json.dumps(active):
                return json.loads(row[0])
        time.sleep(0.05)
    raise AssertionError("compaction did not finish")


def request_shape(requests):
    """The messages of the first model request after the system prompt, as a short list."""
    if not requests:
        return None
    first = requests[0]
    return [{"role": d["role"], "row": d["row"], "head": d["head"][:100], "chars": d["chars"],
             "tool_calls": d["tool_calls"],
             **({"checkpoint_text": d["checkpoint_text"], "checkpoint_rows": d["checkpoint_rows"]}
                if "checkpoint_text" in d else {})}
            for d in first["digest"][1:]]


def summary_in(shape, needle):
    return any(needle in d.get("checkpoint_text", d["head"]) for d in shape or [])


def session_columns(db, sid):
    with readonly(db) as connection:
        return dict(connection.execute("SELECT * FROM session_v2 WHERE id=?", (sid,)).fetchone())


def marker_part(dest, templates, label_prefix):
    """A hand-written marker in two positions, against a compaction the server ran itself."""
    count = 150
    sources = {name: make_rows(dest.server.root.parent / f"rows-{name}.db", dest.ddl, templates,
                               count, name) for name in ("control", "before-newest", "after-last")}
    # Control: the same kind of rows, compacted by the server's own API.
    control = dest.copy(sources["control"], templates, label=f"{label_prefix}control")
    check_visible(dest, control, sources["control"], label="control")
    sid = control["sid"]
    copied_seq = next(r for r in control["records"] if r["kind"] == "plan")["event_seq"]
    mark = dest.standin.count()
    compact_id = "msg_zz" + secrets.token_hex(12)
    value = dest.server.call("POST", f"/api/session/{sid}/compact", {"id": compact_id, "delivery": "queue"})
    emit("control_compact_admitted", response=value)
    marker_data = wait_compaction(dest, sid, compact_id)
    emit("control_compaction", data=marker_data,
         summary_requests=[{"bytes": r["bytes"], "shape_tail": r["digest"][-3:]}
                           for r in dest.standin.since(mark)])
    stored, sequence = stored_after(dest.db, sid, copied_seq)
    emit("control_rows_after_compaction", rows=stored, event_seq=sequence,
         session=session_columns(dest.db, sid),
         compaction_row=table_row(dest.db, compact_id))
    turn, requests = check_turn(dest, control, "marker-control")
    emit("request_shape", label="control", shape=request_shape(requests),
         summary_in_request=summary_in(request_shape(requests), "SERVER_SUMMARY"))
    outcomes = {"control": {"turn": turn, "shape": request_shape(requests),
                            "compaction": table_row(dest.db, compact_id),
                            "session": session_columns(dest.db, sid)}}
    for position in ("before-newest", "after-last"):
        copy = dest.copy(sources[position], templates, marker=position,
                         label=f"{label_prefix}marker-{position}")
        check_visible(dest, copy, sources[position], label=f"marker-{position}")
        before = session_columns(dest.db, copy["sid"])
        turn, requests = check_turn(dest, copy, f"marker-{position}")
        shape = request_shape(requests)
        rows = [d["row"] for d in shape or [] if d["row"] is not None]
        emit("request_shape", label=f"marker-{position}", shape=shape, copied_rows_in_request=rows,
             summary_in_request=summary_in(shape, "SUMMARY_MARKER"),
             expected_rows=[count - 1] if position == "before-newest" else [])
        outcomes[position] = {"turn": turn, "shape": shape,
                              "compaction": table_row(dest.db, copy["plan"]["marker"]["id"]),
                              "session_before_turn": before,
                              "session": session_columns(dest.db, copy["sid"])}
    # Differences between the server's own marker and the hand-written one.
    ours, theirs = outcomes["after-last"], outcomes["control"]
    data_ours = json.loads(ours["compaction"]["data"])
    data_theirs = json.loads(theirs["compaction"]["data"])
    emit("marker_differences",
         compaction_row_columns={k: [theirs["compaction"][k], ours["compaction"][k]]
                                 for k in theirs["compaction"] if k not in ("data",)
                                 and theirs["compaction"][k] != ours["compaction"][k]},
         data_keys_only_server=sorted(set(data_theirs) - set(data_ours)),
         data_keys_only_handwritten=sorted(set(data_ours) - set(data_theirs)),
         data_values_differ={k: [data_theirs[k], data_ours[k]] for k in set(data_theirs) & set(data_ours)
                             if data_theirs[k] != data_ours[k] and k != "summary"},
         server_data=data_theirs, handwritten_data=data_ours,
         session_columns_differ={k: [theirs["session"][k], ours["session"][k]]
                                 for k in theirs["session"] if theirs["session"][k] != ours["session"][k]})


def table_row(db, mid):
    with readonly(db) as connection:
        row = connection.execute("SELECT * FROM session_message WHERE id=?", (mid,)).fetchone()
    return dict(row) if row else None


def attachment_copies(dest, templates, source_db, source_sid):
    """Copy the attachment session twice: only message/sequence/session rows, then every row
    keyed to it. A turn on each shows whether the other tables are needed to run."""
    extra, session, seq = raw_rows(source_db, source_sid)
    emit("attachment_source_rows", counts={k: len(v) for k, v in extra.items()}, event_seq=seq)
    source = {"path": source_db, "sid": source_sid, "count": None}
    with readonly(source_db) as connection:
        source["ids"] = [r[0] for r in connection.execute(
            "SELECT id FROM session_message WHERE session_id=? ORDER BY seq", (source_sid,))]
    source["count"] = len(source["ids"])
    results = {}
    for variant in ("minimal", "full"):
        sid = "ses_mv" + secrets.token_hex(12)
        rows = {}
        if variant == "full":
            # blob before blob_ref, instruction_blob before instruction_state.
            for table in ("blob", "instruction_blob", "session_part", "blob_ref",
                          "instruction_state", "instruction_entry"):
                rows[table] = [dict(r, session_id=sid) if "session_id" in r else dict(r)
                               for r in extra[table]]
        copy = dest.copy(source, templates, label=f"attachments-{variant}", sid=sid,
                         extra_rows=rows, plan_extra={"keep_seq": True, "event_seq": seq})
        check_visible(dest, copy, source, sample_index=0, label=f"attachments-{variant}")
        turn, requests = check_turn(dest, copy, f"attachments-{variant}")
        body = json.dumps(requests[0].get("body")) if requests and "body" in requests[0] else ""
        results[variant] = {"turn_error": turn["error"],
                            "images_in_request": body.count("data:image/png;base64,"),
                            "instruction_text_in_request": "PROBE_INSTRUCTION" in body}
        emit("attachment_copy_turn", variant=variant, **results[variant])
        table_dump(dest.db, sid, f"destination-attachments-{variant}-after-turn")
        if variant == "minimal":
            # Remove it through the server's own API so the full copy can reuse the ids.
            record, value = dest.server.request("DELETE", f"/api/session/{sid}")
            emit("attachment_minimal_deleted", **record, response=str(value)[:300],
                 left=session_rows(dest.db, sid))
    return results


def location_part(dest, templates):
    """What session_v2's directory / path / project_id must name on the destination."""
    elsewhere = dest.server.root / "elsewhere"
    elsewhere.mkdir(exist_ok=True)
    sub = dest.server.work / "sub"
    sub.mkdir(exist_ok=True)
    variants = {
        "baseline": {},
        "directory-missing": {"directory": "/nonexistent/rowmove/missing"},
        "directory-exists-outside-project": {"directory": str(elsewhere)},
        "subdirectory-with-path": {"directory": str(sub), "path": "sub"},
        "project-missing": {"project_id": "f" * 40},
    }
    for name, overrides in variants.items():
        source = make_rows(dest.server.root.parent / f"rows-loc-{name}.db", dest.ddl, templates,
                           40, f"location-{name}")
        copy = dest.copy(source, templates, overrides=overrides, label=f"location-{name}")
        before = session_columns(dest.db, copy["sid"])
        check_visible(dest, copy, source, label=f"location-{name}")
        turn, _ = check_turn(dest, copy, f"location-{name}")
        with readonly(dest.db) as connection:
            projects = [dict(r) for r in connection.execute("SELECT id, worktree FROM project")]
        record, info = dest.server.request("GET", f"/api/session/{copy['sid']}")
        emit("location_result", variant=name, overrides=overrides, turn_error=turn["error"],
             session_before=before, session_after=session_columns(dest.db, copy["sid"]),
             api_session=info, projects=projects)


def omit_part(dest, templates):
    """Leave the last source row out; then, as a contrast, a sequence row one too low."""
    for name, options in (("omit-last", {"omit_last": True}),
                          ("event-seq-one-too-low", {"event_seq_offset": -1})):
        source = make_rows(dest.server.root.parent / f"rows-{name}.db", dest.ddl, templates, 41, name)
        copy = dest.copy(source, templates, label=name, **options)
        check_visible(dest, copy, source, label=name)
        turn, _ = check_turn(dest, copy, name)
        emit("omit_result", variant=name, turn_error=turn["error"],
             stored_after=turn["stored_after_copy"], event_seq_after=turn["event_seq_after"],
             log_trouble=turn["log_trouble"])


def delete_by_id(db, sid, ids, batch=1000):
    """Undo an interrupted copy: delete the written rows by id in short transactions."""
    connection = sqlite3.connect(db, isolation_level=None, timeout=5)
    connection.execute("PRAGMA foreign_keys = OFF")
    held = []
    for start in range(0, len(ids), batch):
        chunk = ids[start:start + batch]
        began = time.monotonic()
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(f"DELETE FROM session_message WHERE session_id=? AND id IN "
                           f"({','.join('?' * len(chunk))})", [sid, *chunk])
        connection.execute("COMMIT")
        held.append(time.monotonic() - began)
    connection.execute("BEGIN IMMEDIATE")
    connection.execute("DELETE FROM event_sequence WHERE aggregate_id=?", (sid,))
    connection.execute("COMMIT")
    connection.close()
    return summary(held)


def interrupted_part(dest, templates):
    """Kill the writer after some transactions; look; delete by id; copy again."""
    source = make_rows(dest.server.root.parent / "rows-kill.db", dest.ddl, templates, 10_000, "kill")
    copy = dest.copy(source, templates, kill_after=4, label="interrupted")
    sid = copy["sid"]
    with readonly(dest.db) as connection:
        written = [r[0] for r in connection.execute(
            "SELECT id FROM session_message WHERE session_id=? ORDER BY seq", (sid,))]
        sequence = connection.execute("SELECT COUNT(*) FROM event_sequence WHERE aggregate_id=?",
                                      (sid,)).fetchone()[0]
        integrity = connection.execute("PRAGMA quick_check").fetchone()[0]
    observed = {"written_rows": len(written), "event_sequence_rows": sequence, "quick_check": integrity}
    for name, (method, path, body) in {
            "get_session": ("GET", f"/api/session/{sid}", None),
            "page": ("GET", f"/api/session/{sid}/message?limit=100&order=asc", None),
            "message_by_id": ("GET", f"/api/session/{sid}/message/{written[0]}", None),
            "prompt": ("POST", f"/api/session/{sid}/prompt", {"text": "PROMPT_HALF_COPIED",
                                                              "delivery": "steer"}),
            "compact": ("POST", f"/api/session/{sid}/compact", {"delivery": "queue"}),
    }.items():
        record, value = dest.server.request(method, path, body)
        observed[name] = {"http": record["http"], "response": str(value)[:400]}
    observed["listed"] = listed(dest.server, sid)[0]
    _, _, other_seconds = dest.server.turn(dest.other, "OTHER_SESSION during half copy")
    observed["other_session_turn_seconds"] = other_seconds
    emit("interrupted_observed", session=sid, **observed)
    undo = delete_by_id(dest.db, sid, written)
    with readonly(dest.db) as connection:
        left = connection.execute("SELECT COUNT(*) FROM session_message WHERE session_id=?",
                                  (sid,)).fetchone()[0]
        orphans = connection.execute("PRAGMA foreign_key_check(session_message)").fetchall()
    emit("interrupted_undone", session=sid, delete_txn_seconds=undo, rows_left=left,
         foreign_key_check=[list(r) for r in orphans])
    again = dest.copy(source, templates, label="interrupted-recopy", sid=sid)
    check_visible(dest, again, source, label="interrupted-recopy")
    check_turn(dest, again, "interrupted-recopy")


def session_first_part(dest, templates):
    """The other order, once: session row first with foreign keys on, rows after it."""
    source = make_rows(dest.server.root.parent / "rows-first.db", dest.ddl, templates, 4000, "first")
    seen = {}

    def look(sid):
        record, info = dest.server.request("GET", f"/api/session/{sid}")
        seen["get_session_http"] = record["http"]
        seen["listed"] = listed(dest.server, sid)[0]
        try:
            ids, _ = dest.server.page_all(sid)
            seen["paged_messages"] = len(ids)
        except AssertionError as exc:
            seen["page_error"] = str(exc)[:400]
        offset = dest.server.log_size()
        try:
            mid = dest.server.prompt(sid, "PROMPT_DURING_HALF_COPY")
            answer = dest.server.wait_idle(sid, mid, timeout=30)
            seconds = None
            seen["turn"] = {"seconds": seconds, "answer": answer.get("id")}
        except AssertionError as exc:
            seen["turn_error"] = str(exc)[:400]
        with readonly(dest.db) as connection:
            seen["server_rows"] = [dict(r) for r in connection.execute(
                "SELECT id, type, seq FROM session_message WHERE session_id=? AND id NOT LIKE 'msg_00%' "
                "ORDER BY seq", (sid,))]
            row = connection.execute("SELECT seq FROM event_sequence WHERE aggregate_id=?",
                                     (sid,)).fetchone()
            seen["event_sequence_during"] = row[0] if row else None
        seen["log_trouble"] = trouble(dest.server, offset)
        emit("session_first_half", session=sid, **seen)

    copy = dest.copy(source, templates, order="session-first", foreign_keys=True,
                     hold_after=2, on_hold=look, label="session-first-fk-on")
    errors = [r for r in copy["records"] if r["kind"] not in ("txn", "plan", "pragmas", "done",
                                                               "foreign_key_check", "holding", "resumed")]
    emit("session_first_result", session=copy["sid"], returncode=copy["returncode"],
         writer_other_lines=errors[:20], half=seen)
    if copy["returncode"] == 0:
        check_visible(dest, copy, source, label="session-first-after")


def functional(binary, root, big):
    standin = StandIn().start()
    source_server = Server(binary, root / "source", provider_config(standin.port))
    dest = None
    try:
        source_server.start()
        templates = import_templates(source_server)
        attach_sid = attachment_session(source_server)
        source_server.stop()
        dest = Destination(binary, root / "dest", standin).start()
        for name, sql in schema(dest.db).items():
            emit("schema", name=name, sql=sql)
        steps = [
            ("q1-q2", lambda: q1_q2(dest, templates, big)),
            ("marker", lambda: marker_part(dest, templates, "")),
            ("attachments", lambda: attachment_copies(dest, templates, source_server.db(), attach_sid)),
            ("location", lambda: location_part(dest, templates)),
            ("omit", lambda: omit_part(dest, templates)),
            ("interrupted", lambda: interrupted_part(dest, templates)),
            ("session-first", lambda: session_first_part(dest, templates)),
        ]
        for name, step in steps:
            started = time.monotonic()
            try:
                step()
                emit("step_done", step=name, seconds=round(time.monotonic() - started, 2))
            except Exception as exc:  # report and carry on with the other questions
                import traceback
                emit("step_failed", step=name, error=f"{type(exc).__name__}: {exc}"[:2000],
                     trace=traceback.format_exc()[-4000:])
        _, _, seconds = dest.server.turn(dest.other, "OTHER_SESSION at the end")
        emit("other_session_final_turn", seconds=seconds)
    finally:
        if dest is not None:
            emit("destination_log_trouble", lines=trouble(dest.server, 0)[:200])
            dest.server.stop()
            keep_log(dest.server, root / "logs" / "functional-destination.server.log.gz")
        source_server.stop()
        keep_log(source_server, root / "logs" / "functional-source.server.log.gz")
        standin.stop()


def q1_q2(dest, templates, count):
    source = make_rows(dest.server.root.parent / "rows-q1.db", dest.ddl, templates, count, "q1")
    copy = dest.copy(source, templates, label="q1-copy")
    check_visible(dest, copy, source, label="q1")
    turn, requests = check_turn(dest, copy, "q2")
    stored, _ = stored_after(dest.db, copy["sid"], -1)
    newest = stored[-4:]
    emit("q2_detail", newest_rows=newest, request_bytes=turn["request_bytes"],
         request_row_count=turn["request_row_count"], rows_0_to_n=turn["request_rows_are_0_to_n"])


# --- load part --------------------------------------------------------------------------

def load(binary, root, counts, batches, pauses, settle):
    standin = StandIn().start()
    source_server = Server(binary, root / "source", provider_config(standin.port))
    try:
        source_server.start()
        templates = import_templates(source_server)
        source_server.stop()
        with readonly(source_server.db()) as connection:
            ddl = connection.execute(
                "SELECT sql FROM sqlite_master WHERE name='session_message'").fetchone()[0]
        for count in counts:
            source = make_rows(root / f"rows-{count}.db", ddl, templates, count, f"load-{count}")
            # Above the import route's limit the copy is only useful with the marker, and a
            # turn without one would send the model the whole history; so the large size
            # carries the marker before its newest message.
            marker = "before-newest" if count > 31_000 else None
            for batch in batches:
                for pause in pauses:
                    load_case(binary, root, standin, templates, source, batch, pause, marker, settle)
            source["path"].unlink()
    finally:
        source_server.stop()
        standin.stop()


def load_case(binary, root, standin, templates, source, batch, pause, marker, settle):
    label = f"n{source['count']}-b{batch}-p{int(pause * 1000)}"
    droot = root / f"dest-{label}"
    dest = Destination(binary, droot, standin)
    try:
        dest.start()
        busy = dest.server.create_session("load session")
        runner = Load(dest.server, busy)
        runner.start()
        time.sleep(settle)
        offset = dest.server.log_size()
        write_start = time.time()
        copy = dest.copy(source, templates, batch=batch, pause=pause, marker=marker, label=label)
        write_end = time.time()
        time.sleep(settle)
        runner.stop()
        txns = [r for r in copy["records"] if r["kind"] == "txn"]
        messages = [r for r in txns if r["label"] == "session_message"]
        done = next((r for r in copy["records"] if r["kind"] == "done"), {})
        emit("load_result", label=label, messages=source["count"], batch=batch, pause_s=pause,
             marker=marker, writer_returncode=copy["returncode"], total_s=done.get("total_s"),
             wall_s=round(write_end - write_start, 3), message_txns=len(messages),
             held_s=summary([r["held_s"] for r in messages]),
             wait_s=summary([r["wait_s"] for r in messages]),
             longest_any_txn=max(txns, key=lambda r: r["held_s"]) if txns else None,
             load_turns=phases(runner.turns, write_start, write_end),
             load_turn_count=len(runner.turns),
             log_trouble=trouble(dest.server, offset),
             db_bytes=dest.db.stat().st_size,
             wal_bytes=Path(str(dest.db) + "-wal").stat().st_size if Path(str(dest.db) + "-wal").exists() else None,
             server_memory=rss(dest.server.proc.pid) if dest.server.proc else None,
             disk=shutil.disk_usage(root)._asdict())
        emit("load_turns_raw", label=label, write_start=write_start, write_end=write_end,
             turns=[{"start": round(t["start"], 3), "seconds": round(t["seconds"], 4),
                     "error": t["error"]} for t in runner.turns])
        check_visible(dest, copy, source, label=label)
        if marker:
            turn, requests = check_turn(dest, copy, label)
            shape = request_shape(requests)
            emit("request_shape", label=label, shape=shape,
                 copied_rows_in_request=[d["row"] for d in shape or [] if d["row"] is not None],
                 summary_in_request=summary_in(shape, "SUMMARY_MARKER"),
                 expected_rows=[source["count"] - 1])
    finally:
        dest.server.stop()
        keep_log(dest.server, root / "logs" / f"{label}.server.log.gz")
        shutil.rmtree(droot, ignore_errors=True)


def keep_log(server, target):
    """Keep a gzipped copy of a server's log; the server's own folder is deleted after use."""
    import gzip
    target.parent.mkdir(parents=True, exist_ok=True)
    if server.logpath.exists():
        with server.logpath.open("rb") as raw, gzip.open(target, "wb") as packed:
            shutil.copyfileobj(raw, packed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--part", choices=["functional", "load"], required=True)
    parser.add_argument("--big", type=int, default=30_000,
                        help="messages in the session copied for listing/paging/turn checks")
    parser.add_argument("--counts", type=int, nargs="+", default=[30_000, 123_000])
    parser.add_argument("--batches", type=int, nargs="+", default=[1000, 5000])
    parser.add_argument("--pauses", type=float, nargs="+", default=[0.0, 0.05])
    parser.add_argument("--settle", type=float, default=10.0,
                        help="seconds of load turns before and after each copy")
    args = parser.parse_args()
    root = args.root.resolve()
    checkout = HERE.parents[1]
    if root == checkout or checkout in root.parents:
        parser.error("--root must be outside the checkout, under the job's TMPDIR")
    root.mkdir(parents=True, exist_ok=True)
    emit("environment", part=args.part, python=sys.version, sqlite=sqlite3.sqlite_version,
         version=subprocess.check_output([str(args.binary), "--version"], text=True).strip(),
         cpus=os.cpu_count(), disk=shutil.disk_usage(root)._asdict(),
         memory_max=next((Path(p).read_text().strip() for p in (
             "/sys/fs/cgroup/" + Path("/proc/self/cgroup").read_text().strip().split("::")[-1].lstrip("/") + "/memory.max",
             "/sys/fs/cgroup/memory.max") if Path(p).exists()), None))
    if args.part == "functional":
        functional(args.binary, root, args.big)
    else:
        load(args.binary, root, args.counts, args.batches, args.pauses, args.settle)


if __name__ == "__main__":
    main()
