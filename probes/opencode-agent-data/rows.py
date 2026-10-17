"""SQLite-only operations; the CLI refuses paths outside this probe's scratch tree."""
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import time

MIB = 1024 * 1024
TABLES = ("session", "message", "part", "todo")


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def connect(db, readonly=False, timeout: float = 5):
    conn = sqlite3.connect(Path(db).as_uri() + ("?mode=ro" if readonly else "?mode=rw"),
                           uri=True, timeout=timeout)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def insert(conn, table, row):
    columns = list(row)
    conn.execute('INSERT INTO "%s" (%s) VALUES (%s)' % (
        table, ",".join('"%s"' % key for key in columns), ",".join("?" for _ in columns)),
        [row[key] for key in columns])


def replace(db, sid):
    """Replace a previously exercised ref, preserving valid provider/model metadata."""
    with connect(db) as conn:
        conn.execute("BEGIN IMMEDIATE")
        session = dict(conn.execute("SELECT * FROM session WHERE id=?", (sid,)).fetchone())
        messages = [dict(row) for row in conn.execute(
            "SELECT * FROM message WHERE session_id=? ORDER BY time_created,id", (sid,))]
        parts = [dict(row) for row in conn.execute(
            "SELECT * FROM part WHERE session_id=? ORDER BY time_created,id", (sid,))]
        for table in ("part", "message", "todo"):
            conn.execute("DELETE FROM %s WHERE session_id=?" % table, (sid,))
        session["title"] = "REPLACED_SESSION"
        session["time_archived"] = None
        conn.execute("UPDATE session SET %s WHERE id=?" % ",".join(
            '"%s"=?' % key for key in session if key != "id"),
            [value for key, value in session.items() if key != "id"] + [sid])
        for row in messages:
            insert(conn, "message", row)
        for row in parts:
            data = json.loads(row["data"])
            if data.get("type") == "text":
                data["text"] = data["text"].replace("OLD_HISTORY", "REPLACED_HISTORY").replace(
                    "PROBE_DONE", "REPLACED_ANSWER")
                row["data"] = json.dumps(data)
            insert(conn, "part", row)
        now = int(time.time() * 1000)
        insert(conn, "todo", {"session_id": sid, "content": "REPLACED_TODO", "status": "pending",
                              "priority": "high", "position": 0, "time_created": now, "time_updated": now})
        return {"messages": len(messages), "parts": len(parts), "todos": 1,
                "lease_at_write": [dict(row) for row in conn.execute(
                    "SELECT * FROM session_run_lease WHERE session_id=?", (sid,))]}


def ref_rows(conn, sid):
    ids = [row[0] for row in conn.execute("""WITH RECURSIVE tree(id) AS (
        SELECT id FROM session WHERE id=? UNION SELECT session.id FROM session JOIN tree ON parent_id=tree.id
        ) SELECT id FROM tree ORDER BY id""", (sid,))]
    for table in TABLES:
        key_column = "id" if table == "session" else "session_id"
        order = "time_created,id" if table in ("message", "part") else ("position" if table == "todo" else "id")
        for child in ids:
            for row in conn.execute('SELECT * FROM "%s" WHERE "%s"=? ORDER BY %s' % (
                    table, key_column, order), (child,)):
                yield table, dict(row)


def row_key(table, row):
    return [row["session_id"], row["position"]] if table == "todo" else row["id"]


def export(db, sid, destination, previous=None):
    """Scan a consistent read-only cut; hash stored JSON column text without parsing it."""
    previous = previous or {}
    hashes = {}
    rows = changed = byte_count = over_cap = 0
    largest = 0
    start = time.perf_counter()
    with connect(db, readonly=True) as conn, Path(destination).open("wb") as output:
        conn.execute("BEGIN")
        for table, row in ref_rows(conn, sid):
            rows += 1
            key = row_key(table, row)
            identity = (table, json.dumps(key))
            digest = hashlib.sha256(encode(row)).hexdigest()
            hashes[identity] = digest
            if previous.get(identity) == digest:
                continue
            record = encode({"table": table, "key": key, "hash": digest, "row": row}) + b"\n"
            output.write(record)
            byte_count += len(record)
            changed += 1
            largest = max(largest, len(record))
            over_cap += len(record) > MIB
        for table, key in sorted(previous.keys() - hashes.keys()):
            record = encode({"table": table, "key": json.loads(key), "deleted": True}) + b"\n"
            output.write(record)
            changed += 1
            byte_count += len(record)
    return {"seconds": round(time.perf_counter() - start, 6), "scanned_rows": rows, "emitted_rows": changed,
            "row_log_bytes": byte_count, "door_records_1mib": math.ceil(byte_count / MIB),
            "largest_record_bytes": largest, "records_over_1mib": over_cap}, hashes


def benchmark(db, sid, root, count=50000):
    if count < 50000:
        raise ValueError("the size probe requires at least 50,000 parts")
    # Deterministic varied text/tool payloads model stored transcript bytes, not compressibility.
    start = time.perf_counter()
    with connect(db) as conn:
        template = dict(conn.execute("SELECT * FROM message WHERE session_id=? LIMIT 1", (sid,)).fetchone())
        message_id = template["id"]
        conn.execute("DELETE FROM part WHERE session_id=?", (sid,))
        now = int(time.time() * 1000)
        for index in range(count):
            size = (256, 1024, 4096, 8192, 12288)[index % 5]
            if index % 6250 == 0:
                size = 1250000
            text = ("src/session.ts:42 sample tool output and reasoning line\n" * (size // 54 + 2))[:size]
            if index % 3 == 0:
                data = {"type": "tool", "tool": "read", "callID": "call_%d" % index,
                        "state": {"status": "completed", "input": {"filePath": "src/session.ts"},
                                  "output": text, "title": "Read file", "metadata": {},
                                  "time": {"start": now, "end": now + 1}}}
            else:
                data = {"type": "text" if index % 3 == 1 else "reasoning", "text": text}
            insert(conn, "part", {"id": "prt_synthetic_%08d" % index, "message_id": message_id,
                                  "session_id": sid, "time_created": now + index, "time_updated": now + index,
                                  "data": json.dumps(data, separators=(",", ":"))})
    seed_seconds = time.perf_counter() - start
    start = time.perf_counter()
    total = raw_bytes = 0
    with connect(db, readonly=True) as conn:
        conn.execute("BEGIN")
        for _table, row in ref_rows(conn, sid):
            total += 1
            raw_bytes += sum(len(value.encode()) for value in row.values() if isinstance(value, str))
    read_seconds = time.perf_counter() - start
    first, hashes = export(db, sid, root / "first.jsonl")
    with connect(db) as conn:
        for index in range(1, 101):
            row = conn.execute("SELECT data FROM part WHERE id=?", ("prt_synthetic_%08d" % index,)).fetchone()
            data = json.loads(row[0])
            if data["type"] == "tool":
                data["state"]["output"] += "\nCHANGED"
            else:
                data["text"] += "\nCHANGED"
            conn.execute("UPDATE part SET data=?,time_updated=? WHERE id=?", (
                json.dumps(data, separators=(",", ":")), now + count, "prt_synthetic_%08d" % index))
    second, _ = export(db, sid, root / "incremental.jsonl", hashes)
    assert second["emitted_rows"] == 100, second
    return {"parts": count, "seed_seconds": round(seed_seconds, 6), "raw_string_bytes": raw_bytes,
            "read_rows": total, "read_seconds": round(read_seconds, 6), "first": first, "incremental": second}
