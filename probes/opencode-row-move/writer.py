#!/usr/bin/env python3
"""Place one session's rows into a RUNNING OpenCode 2.2.3 server's SQLite store.

This is the rehearsal's second process: it opens the destination database next to the
server and writes, in this order, the session's `session_message` rows in short
transactions (with an optional hand-written compaction marker among them), then its
`event_sequence` row, then any other rows keyed to it, and its `session_v2` row last.
Until that last row exists the server has no such session, so nothing half-written can
be listed or prompted. Because the message rows reference `session_v2.id`, this
connection runs with foreign keys OFF; after the session row it runs
`PRAGMA foreign_key_check` to prove every earlier row now has its parent.

It prints one JSON line per step, so the driver can time each transaction and can kill
this process part-way to rehearse an interrupted copy.

Input is a JSON plan file, written by `Destination.copy` in `rehearse.py`, naming the
source rows database, the session row and the options.
"""

import json
import os
from pathlib import Path
import sqlite3
import sys
import time

MESSAGE_COLUMNS = ("id", "session_id", "type", "seq", "time_created", "time_updated", "data")


def emit(kind, **values):
    print(json.dumps({"kind": kind, "t": round(time.time(), 4), "pid": os.getpid(), **values}),
          flush=True)


def placed_rows(plan, source):
    """The rows to write, in seq order, with the seq this writer assigns to each.

    The source rows keep their own order; this writer numbers them from `first_seq`.
    A marker placed `before-newest` takes the number after the second-newest message,
    so the newest message comes after it; `after-last` puts it after every message.
    """
    rows = [dict(zip(MESSAGE_COLUMNS, row)) for row in source.execute(
        f"SELECT {', '.join(MESSAGE_COLUMNS)} FROM session_message WHERE session_id=? ORDER BY seq",
        (plan["source_session"],))]
    if plan.get("omit_last"):
        rows = rows[:-1]
    marker = plan.get("marker")
    if marker:
        position = {"before-newest": len(rows) - 1, "after-last": len(rows)}[marker["position"]]
        anchor = rows[position - 1]
        through = rows[position - 1]["id"]
        data = {"metadata": {"cortexkit_checkpoint": {
                    "checkpoint": marker["checkpoint"], "session": plan["session_id"],
                    "through": through}},
                "time": {"created": anchor["time_created"] + 1},
                "status": "completed", "reason": "manual",
                "model": marker["model"], "summary": marker["summary"]}
        rows.insert(position, {"id": marker["id"], "session_id": plan["session_id"],
                               "type": "compaction", "seq": None,
                               "time_created": anchor["time_created"] + 1,
                               "time_updated": anchor["time_created"] + 1,
                               "data": json.dumps(data, separators=(",", ":"))})
    for number, row in enumerate(rows):
        row["session_id"] = plan["session_id"]
        # A session that already ran on a server has blob_ref rows naming message seqs;
        # those keep their source numbers instead.
        if not plan.get("keep_seq"):
            row["seq"] = plan.get("first_seq", 0) + number
    return rows


def transaction(connection, label, statements, **extra):
    """Run statements in one BEGIN IMMEDIATE transaction and report how long it held the lock.

    BEGIN IMMEDIATE takes SQLite's write lock at once, so `wait_s` is the time spent waiting
    for the server to release it and `held_s` is the time from taking it to COMMIT returning.
    """
    started = time.monotonic()
    connection.execute("BEGIN IMMEDIATE")
    locked = time.monotonic()
    rows = 0
    for sql, values in statements:
        if isinstance(values, list):
            connection.executemany(sql, values)
            rows += len(values)
        else:
            connection.execute(sql, values)
            rows += 1
    connection.execute("COMMIT")
    done = time.monotonic()
    emit("txn", label=label, rows=rows, wait_s=round(locked - started, 6),
         held_s=round(done - locked, 6), **extra)
    return done - locked


def main():
    plan = json.loads(Path(sys.argv[1]).read_text())
    sid = plan["session_id"]
    source = sqlite3.connect(f"file:{plan['source_db']}?mode=ro", uri=True)
    rows = placed_rows(plan, source)
    source.close()
    session_row = plan["session_row"]
    session_row["id"] = sid

    # isolation_level=None: this script issues BEGIN/COMMIT itself, so each transaction
    # is exactly the batch it times. timeout=5 matches the server's own busy_timeout.
    dest = sqlite3.connect(plan["dest_db"], isolation_level=None, timeout=5)
    foreign_keys = 1 if plan.get("foreign_keys") else 0
    # The setting has no effect inside an open transaction, so it is set before the first
    # BEGIN and read back.
    dest.execute(f"PRAGMA foreign_keys = {'ON' if foreign_keys else 'OFF'}")
    actual = dest.execute("PRAGMA foreign_keys").fetchone()[0]
    emit("pragmas", foreign_keys=actual,
         journal_mode=dest.execute("PRAGMA journal_mode").fetchone()[0],
         busy_timeout_ms=dest.execute("PRAGMA busy_timeout").fetchone()[0],
         wal_autocheckpoint=dest.execute("PRAGMA wal_autocheckpoint").fetchone()[0])
    assert actual == foreign_keys, (actual, foreign_keys)

    # Refuse to touch a destination that already holds this session or any of its ids.
    if dest.execute("SELECT 1 FROM session_v2 WHERE id=?", (sid,)).fetchone():
        emit("refused", reason="session id exists")
        sys.exit(3)
    clash = 0
    for start in range(0, len(rows), 500):
        ids = [row["id"] for row in rows[start:start + 500]]
        clash += dest.execute(f"SELECT COUNT(*) FROM session_message WHERE id IN "
                              f"({','.join('?' * len(ids))})", ids).fetchone()[0]
    if clash:
        emit("refused", reason="message ids exist", count=clash)
        sys.exit(3)

    insert_session = (f"INSERT INTO session_v2 ({', '.join(session_row)}) VALUES "
                      f"({', '.join('?' * len(session_row))})", tuple(session_row.values()))
    insert_message = (f"INSERT INTO session_message ({', '.join(MESSAGE_COLUMNS)}) VALUES "
                      f"({', '.join('?' * len(MESSAGE_COLUMNS))})")
    last_seq = plan.get("event_seq", rows[-1]["seq"]) + plan.get("event_seq_offset", 0)
    emit("plan", session_id=sid, messages=len(rows), first_id=rows[0]["id"],
         last_id=rows[-1]["id"], last_seq=rows[-1]["seq"], event_seq=last_seq,
         batch=plan["batch"], pause_s=plan.get("pause_s", 0), order=plan["order"],
         marker=[r["id"] for r in rows if r["type"] == "compaction"])

    started = time.monotonic()
    if plan["order"] == "session-first":
        transaction(dest, "session_v2", [insert_session])
    batch, pause = plan["batch"], plan.get("pause_s", 0)
    longest = 0.0
    for number, start in enumerate(range(0, len(rows), batch)):
        chunk = [tuple(row[c] for c in MESSAGE_COLUMNS) for row in rows[start:start + batch]]
        held = transaction(dest, "session_message", [(insert_message, chunk)], batch_no=number,
                           first_seq=chunk[0][3], last_seq=chunk[-1][3])
        longest = max(longest, held)
        hold = plan.get("hold_after_batches")
        if hold is not None and number + 1 == hold:
            # Let the driver look at the destination while the copy is half done.
            emit("holding", batches=number + 1)
            while not Path(plan["hold_file"]).exists():
                time.sleep(0.05)
            emit("resumed")
        if pause:
            time.sleep(pause)
    transaction(dest, "event_sequence", [(
        "INSERT INTO event_sequence (aggregate_id, seq, owner_id) VALUES (?, ?, NULL)",
        (sid, last_seq))])
    for table, extra_rows in (plan.get("extra_rows") or {}).items():
        if extra_rows:
            columns = list(extra_rows[0])
            # Blobs are shared by content hash across sessions; one may already be there.
            verb = "INSERT OR IGNORE" if table in ("blob", "instruction_blob") else "INSERT"
            transaction(dest, table, [(
                f"{verb} INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
                [tuple(r[c] for c in columns) for r in extra_rows])])
    if plan["order"] == "session-last":
        transaction(dest, "session_v2", [insert_session])
    checks = {}
    for table in ("session_message", "session_part", "blob_ref", "instruction_state",
                  "instruction_entry", "event"):
        checks[table] = [list(r) for r in dest.execute(f"PRAGMA foreign_key_check({table})")]
    emit("foreign_key_check", connection_foreign_keys=actual, results=checks)
    emit("done", session_id=sid, messages=len(rows), total_s=round(time.monotonic() - started, 4),
         longest_held_s=round(longest, 6))
    dest.close()


if __name__ == "__main__":
    main()
