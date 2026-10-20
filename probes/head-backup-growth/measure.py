#!/usr/bin/env python3
"""Measure recent OpenCode row-log and Pi JSONL growth without writing inputs."""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import statistics
import struct
import time

TABLES = ("session", "message", "part", "todo")
FRAME_PREFIX_BYTES = 8
DEFAULT_HEAD_LIST = Path(__file__).resolve().parents[2] / ".cortexkit/internal-docs/research/heads-2026-10-20.txt"


def iso_day(value: date) -> str:
    return value.isoformat()


def iso_utc_time(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utc_day_from_ms(value: object) -> date | None:
    if not isinstance(value, (int, float)):
        return None
    try:
        return datetime.fromtimestamp(float(value) / 1000, timezone.utc).date()
    except (OverflowError, OSError, ValueError):
        return None


def parse_timestamp(value: object) -> datetime | None:
    if isinstance(value, (int, float)):
        try:
            seconds = float(value) / 1000 if abs(float(value)) >= 100_000_000_000 else float(value)
            return datetime.fromtimestamp(seconds, timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
        except ValueError:
            try:
                number = float(value)
                return parse_timestamp(number)
            except ValueError:
                return None
    return None


def find_line_timestamp(value: object) -> datetime | None:
    # Pi's JSONL event timestamp is a top-level field. Do not search message or
    # tool payloads, where an unrelated nested timestamp would misdate a line.
    if not isinstance(value, dict):
        return None
    for key in ("timestamp", "time"):
        if key in value:
            found = parse_timestamp(value[key])
            if found is not None:
                return found
    return None


def metric() -> dict:
    return {
        "rows": 0,
        "bytes": 0,
        "column_bytes": 0,
        "created": {"rows": 0, "bytes": 0, "column_bytes": 0},
        "updated": {"rows": 0, "bytes": 0, "column_bytes": 0},
    }


def add_metric(target: dict, category: str, byte_count: int, column_bytes: int) -> None:
    target["rows"] += 1
    target["bytes"] += byte_count
    target["column_bytes"] += column_bytes
    target[category]["rows"] += 1
    target[category]["bytes"] += byte_count
    target[category]["column_bytes"] += column_bytes


def merge_metrics(items) -> dict:
    result = metric()
    for item in items:
        if not item:
            continue
        result["rows"] += item["rows"]
        result["bytes"] += item["bytes"]
        result["column_bytes"] += item["column_bytes"]
        for category in ("created", "updated"):
            result[category]["rows"] += item[category]["rows"]
            result[category]["bytes"] += item[category]["bytes"]
            result[category]["column_bytes"] += item[category]["column_bytes"]
    return result


def byte_metric() -> dict:
    return {"rows": 0, "bytes": 0, "column_bytes": 0}


def add_byte_metric(target: dict, framed_bytes: int, column_bytes: int) -> None:
    target["rows"] += 1
    target["bytes"] += framed_bytes
    target["column_bytes"] += column_bytes


def merge_byte_metrics(items) -> dict:
    result = byte_metric()
    for item in items:
        result["rows"] += item["rows"]
        result["bytes"] += item["bytes"]
        result["column_bytes"] += item["column_bytes"]
    return result


class Reads:
    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection
        self.durations: dict[str, list[float]] = defaultdict(list)

    def rows(self, label: str, sql: str, params=()) -> list[tuple]:
        start = time.perf_counter_ns()
        self.connection.execute("BEGIN")
        try:
            cursor = self.connection.execute(sql, params)
            result = cursor.fetchall()
            cursor.close()
            self.connection.execute("COMMIT")
            return result
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        finally:
            self.durations[label].append((time.perf_counter_ns() - start) / 1_000_000)

    def scalar(self, label: str, sql: str, params=()):
        result = self.rows(label, sql, params)
        return result[0][0] if result else None

    def summary(self) -> dict:
        result = {}
        for label, values in sorted(self.durations.items()):
            ordered = sorted(values)
            def percentile(p: float) -> float:
                return round(ordered[min(len(ordered) - 1, math.ceil(p * len(ordered)) - 1)], 3)
            result[label] = {
                "transactions": len(values),
                "min_ms": round(ordered[0], 3),
                "median_ms": round(statistics.median(ordered), 3),
                "p95_ms": percentile(0.95),
                "max_ms": round(ordered[-1], 3),
            }
        return result


def load_heads(path: Path) -> tuple[list[dict], list[dict]]:
    opencode, pi = [], []
    for line in path.read_text(encoding="utf-8").splitlines():
        fields = line.split()
        if len(fields) != 3:
            continue
        name, harness, session_id = fields
        entry = {"name": name, "id": session_id}
        if harness.lower() == "opencode":
            opencode.append(entry)
        elif harness.lower() == "pi":
            pi.append(entry)
    return opencode, pi


def root_map(reads: Reads, chunk_rows: int) -> tuple[dict[str, str | None], int]:
    maximum = int(reads.scalar("session-max-rowid", "SELECT COALESCE(MAX(rowid), 0) FROM session") or 0)
    parents: dict[str, str | None] = {}
    for first in range(1, maximum + 1, chunk_rows):
        rows = reads.rows(
            "session-metadata",
            "SELECT rowid, id, parent_id FROM session WHERE rowid >= ? AND rowid < ? ORDER BY rowid",
            (first, first + chunk_rows),
        )
        for _, session_id, parent_id in rows:
            parents[str(session_id)] = str(parent_id) if parent_id is not None else None

    roots: dict[str, str | None] = {}
    for session_id in parents:
        current = session_id
        seen = set()
        while current in parents and current not in seen:
            seen.add(current)
            parent = parents[current]
            if parent is None:
                roots[session_id] = current
                break
            current = parent
        else:
            roots[session_id] = None
        if session_id not in roots:
            roots[session_id] = None
    return roots, len(parents)


class RawText(bytes):
    """SQLite TEXT whose original bytes are not valid UTF-8."""


def sqlite_text_factory(raw: bytes) -> str | RawText:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return RawText(raw)


def cell_parts(value: object) -> tuple[bytes, object, int]:
    """Return hash encoding, serde-compatible Cell JSON, and payload bytes."""
    if value is None:
        return b"\x00", "Null", 0
    if isinstance(value, int):
        return b"\x01" + value.to_bytes(8, "big", signed=True), {"Integer": value}, 8
    if isinstance(value, float):
        bits = int.from_bytes(struct.pack(">d", value), "big")
        return b"\x02" + bits.to_bytes(8, "big"), {"Real": bits}, 8
    if isinstance(value, RawText):
        raw = bytes(value)
        return b"\x03" + len(raw).to_bytes(8, "big") + raw, {"RawText": list(raw)}, len(raw)
    if isinstance(value, str):
        raw = value.encode("utf-8")
        return b"\x03" + len(raw).to_bytes(8, "big") + raw, {"Text": value}, len(raw)
    if isinstance(value, bytes):
        return b"\x04" + len(value).to_bytes(8, "big") + value, {"Blob": list(value)}, len(value)
    raise TypeError(f"unsupported SQLite value type: {type(value).__name__}")


def compact_json_bytes(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def row_hash(columns: list[str], values: tuple) -> str:
    value_by_column = dict(zip(columns, values))
    digest = hashlib.sha256()
    digest.update(b"oc-row-v1\x00")
    digest.update(len(columns).to_bytes(8, "big"))
    for name in sorted(columns):
        name_bytes = name.encode("utf-8")
        digest.update(len(name_bytes).to_bytes(8, "big"))
        digest.update(name_bytes)
        cell_encoding, _, _ = cell_parts(value_by_column[name])
        digest.update(cell_encoding)
    return digest.hexdigest()


RUST_FRAME_HEX = (
    "00000000000001117b227461626c65223a226d657373616765222c226b6579223a"
    "2273616d706c652d6964222c2268617368223a226166626365666339306233653963"
    "303838333132613535643533373534666535353663663733626163346433663364"
    "3935356533353734333633333164636437222c22726f77223a7b22626c6f62223a"
    "7b22426c6f62223a5b302c3235355d7d2c22636f756e74223a7b22496e7465676572"
    "223a377d2c226964223a7b2254657874223a2273616d706c652d6964227d2c226e"
    "6f7468696e67223a224e756c6c222c22726174696f223a7b225265616c223a3436"
    "30393433343231383631333730323635367d2c2274657874223a7b225465787422"
    "3a227b5c22785c223a317d227d7d7d"
)
RUST_FRAME_HASH = "afbcefc90b3e9c088312a55d53754fe556cf73bac4d3f3d955e357436331dcd7"


def encode_row_frame(table: str, columns: list[str], values: tuple) -> tuple[bytes, int]:
    """Port codec.rs Cell, row_hash, Record::Row, and write_frame for one row."""
    value_by_column = dict(zip(columns, values))
    row = {}
    raw_column_bytes = 0
    for name in sorted(columns):
        _, serialized_cell, payload_bytes = cell_parts(value_by_column[name])
        row[name] = serialized_cell
        raw_column_bytes += payload_bytes

    if table == "todo":
        session_id = value_by_column.get("session_id")
        position = value_by_column.get("position")
        if not isinstance(session_id, str) or not isinstance(position, int):
            raise ValueError("todo row has an invalid composite key")
        key = compact_json_bytes([session_id, position]).decode("utf-8")
    else:
        key = value_by_column.get("id")
        if not isinstance(key, str):
            raise ValueError(f"{table} row has no UTF-8 text id")

    record = {"table": table, "key": key, "hash": row_hash(columns, values), "row": row}
    body = compact_json_bytes(record)
    frame = len(body).to_bytes(FRAME_PREFIX_BYTES, "big") + body
    return frame, raw_column_bytes


def row_record_measure(table: str, columns: list[str], values: tuple) -> tuple[int, int]:
    """Return exact codec frame length and raw SQLite cell-payload length."""
    frame, raw_column_bytes = encode_row_frame(table, columns, values)
    return len(frame), raw_column_bytes


def self_test() -> None:
    columns = ["blob", "count", "id", "nothing", "ratio", "text"]
    values = (b"\x00\xff", 7, "sample-id", None, 1.5, '{"x":1}')
    frame, _ = encode_row_frame("message", columns, values)
    actual_hash = row_hash(columns, values)
    if frame.hex() != RUST_FRAME_HEX or actual_hash != RUST_FRAME_HASH:
        raise SystemExit("Rust codec frame vector mismatch")
    print("Rust codec sample frame - passed (one row, exact bytes and hash)")


def db_measure(db_path: Path, heads: list[dict], days: list[date], chunk_rows: int, base_chunk_rows: int) -> dict:
    uri = "file:" + db_path.as_posix() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=1.0, isolation_level=None)
    connection.text_factory = sqlite_text_factory
    connection.execute("PRAGMA query_only=ON")
    reads = Reads(connection)

    # Capture indexes and schema before scanning any rows. Indexes are recorded
    # first so the subsequent range strategy is explicit in the evidence.
    columns_by_table: dict[str, list[str]] = {}
    indexes: dict[str, list[dict]] = {}
    for table in TABLES:
        table_indexes = []
        for index in reads.rows("index-metadata", f'PRAGMA index_list("{table}")'):
            name = index[1]
            indexed_columns = [row[2] for row in reads.rows("index-metadata", f'PRAGMA index_info("{name}")')]
            table_indexes.append({"name": name, "columns": indexed_columns})
        indexes[table] = table_indexes
    for table in TABLES:
        info = reads.rows("schema-metadata", f'PRAGMA table_info("{table}")')
        columns_by_table[table] = [row[1] for row in info]

    roots, session_count = root_map(reads, chunk_rows)
    windows = {}
    day_set = set(days)
    for day in days:
        start_ms = int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp() * 1000)
        end_ms = start_ms + 86_400_000
        windows[day] = (start_ms, end_ms)

    # Metrics are emitted per current row change event. A row created on one
    # date and subsequently updated on another appears once on each date.
    per_day_table = {day: {table: metric() for table in TABLES} for day in days}
    per_day_root: dict[date, dict[str, dict[str, dict]]] = {
        day: defaultdict(lambda: {table: metric() for table in TABLES}) for day in days
    }
    orphan_metrics = {day: {table: metric() for table in TABLES} for day in days}
    scanned = {}

    for table in TABLES:
        max_rowid = int(reads.scalar(f"{table}-max-rowid", f'SELECT COALESCE(MAX(rowid), 0) FROM "{table}"') or 0)
        row_count = 0
        columns = columns_by_table[table]
        select_columns = ", ".join('"' + name.replace('"', '""') + '"' for name in columns)
        predicate = "((time_created >= ? AND time_created < ?) OR (time_created < ? AND time_updated >= ? AND time_updated < ?))"
        for first in range(1, max_rowid + 1, chunk_rows):
            lower_day = days[0]
            upper_day = days[-1] + timedelta(days=1)
            start_ms = windows[lower_day][0]
            end_ms = windows[upper_day - timedelta(days=1)][1]
            params = (first, first + chunk_rows, start_ms, end_ms, end_ms, start_ms, end_ms)
            sql = (
                f'SELECT {select_columns} FROM "{table}" '
                f'WHERE rowid >= ? AND rowid < ? AND {predicate} ORDER BY rowid'
            )
            rows = reads.rows(f"{table}-rowid-chunks", sql, params)
            row_count += len(rows)
            for values in rows:
                row = dict(zip(columns, values))
                created_day = utc_day_from_ms(row.get("time_created"))
                updated_day = utc_day_from_ms(row.get("time_updated"))
                session_id = row.get("id") if table == "session" else row.get("session_id")
                root_id = roots.get(str(session_id)) if session_id is not None else None
                record_bytes, column_bytes = row_record_measure(table, columns, values)

                events = []
                if created_day in day_set:
                    events.append((created_day, "created"))
                if updated_day is not None and updated_day in day_set and created_day is not None and created_day < updated_day:
                    events.append((updated_day, "updated"))
                for event_day, category in events:
                    add_metric(per_day_table[event_day][table], category, record_bytes, column_bytes)
                    if root_id is None:
                        add_metric(orphan_metrics[event_day][table], category, record_bytes, column_bytes)
                    else:
                        add_metric(per_day_root[event_day][root_id][table], category, record_bytes, column_bytes)
        scanned[table] = {"matched_rows": row_count, "max_rowid": max_rowid}

    base_table_totals = {table: byte_metric() for table in TABLES}
    base_per_root: dict[str, dict[str, dict]] = defaultdict(lambda: {table: byte_metric() for table in TABLES})
    base_orphans = {table: byte_metric() for table in TABLES}
    base_scanned = {}
    for table in TABLES:
        max_rowid = int(reads.scalar(f"{table}-base-max-rowid", f'SELECT COALESCE(MAX(rowid), 0) FROM "{table}"') or 0)
        columns = columns_by_table[table]
        select_columns = ", ".join('"' + name.replace('"', '""') + '"' for name in columns)
        row_count = 0
        for first in range(1, max_rowid + 1, base_chunk_rows):
            sql = (
                f'SELECT {select_columns} FROM "{table}" '
                "WHERE rowid >= ? AND rowid < ? ORDER BY rowid"
            )
            rows = reads.rows(f"{table}-base-rowid-chunks", sql, (first, first + base_chunk_rows))
            row_count += len(rows)
            for values in rows:
                row = dict(zip(columns, values))
                session_id = row.get("id") if table == "session" else row.get("session_id")
                root_id = roots.get(str(session_id)) if session_id is not None else None
                framed_bytes, column_bytes = row_record_measure(table, columns, values)
                add_byte_metric(base_table_totals[table], framed_bytes, column_bytes)
                if root_id is None:
                    add_byte_metric(base_orphans[table], framed_bytes, column_bytes)
                else:
                    add_byte_metric(base_per_root[root_id][table], framed_bytes, column_bytes)
        base_scanned[table] = {"rows": row_count, "max_rowid": max_rowid}

    base_all = merge_byte_metrics(base_table_totals.values())
    base_root_totals = {
        root_id: merge_byte_metrics(tables.values())
        for root_id, tables in base_per_root.items()
    }
    listed_root_ids = {head["id"] for head in heads if roots.get(head["id"]) == head["id"]}
    base_heads_total = merge_byte_metrics(
        base_root_totals[root_id] for root_id in listed_root_ids if root_id in base_root_totals
    )
    base_head_rows = []
    for head in heads:
        is_root = roots.get(head["id"]) == head["id"]
        totals = base_root_totals.get(head["id"], byte_metric()) if is_root else byte_metric()
        share = 100 * totals["bytes"] / base_all["bytes"] if base_all["bytes"] else 0.0
        base_head_rows.append({
            "name": head["name"], "id": head["id"],
            "found": head["id"] in roots, "is_root": is_root,
            **totals, "share_of_row_log_database_percent": round(share, 6),
        })
    base_other = {
        key: base_all[key] - base_heads_total[key]
        for key in ("rows", "bytes", "column_bytes")
    }
    base_result = {
        "tables": base_table_totals,
        "all": base_all,
        "heads": {
            **base_heads_total,
            "share_of_row_log_database_percent": round(
                100 * base_heads_total["bytes"] / base_all["bytes"], 6
            ) if base_all["bytes"] else 0.0,
        },
        "other_roots_and_unassigned": base_other,
        "head_rows": base_head_rows,
        "orphan_rows": merge_byte_metrics(base_orphans.values()),
        "scanned": base_scanned,
    }

    output_days = []
    for day in days:
        table_totals = per_day_table[day]
        all_total = merge_metrics(table_totals.values())
        root_totals = {
            root_id: merge_metrics(tables.values())
            for root_id, tables in per_day_root[day].items()
        }
        head_rows = []
        head_ids = set()
        for head in heads:
            root_id = roots.get(head["id"])
            if root_id == head["id"]:
                head_ids.add(root_id)
            is_root = root_id == head["id"]
            head_metric = root_totals.get(head["id"], metric()) if is_root else metric()
            head_rows.append({"name": head["name"], "id": head["id"], "found": head["id"] in roots, "rows": head_metric["rows"], "bytes": head_metric["bytes"], "column_bytes": head_metric["column_bytes"], "tables": {
                table: per_day_root[day].get(head["id"], {}).get(table, metric()) if is_root else metric()
                for table in TABLES
            }, "is_root": is_root})
        head_total = merge_metrics(root_totals[root_id] for root_id in head_ids if root_id in root_totals)
        roots_total = merge_metrics(root_totals.values())
        top_roots = sorted(
            ({"id": root_id, "rows": value["rows"], "bytes": value["bytes"], "column_bytes": value["column_bytes"]} for root_id, value in root_totals.items()),
            key=lambda item: (-item["bytes"], item["id"]),
        )[:20]
        output_days.append({
            "date": iso_day(day),
            "tables": table_totals,
            "all": all_total,
            "roots": roots_total,
            "heads": head_total,
            "other_roots_and_unassigned": merge_metrics([all_total, {
                "rows": -head_total["rows"], "bytes": -head_total["bytes"], "column_bytes": -head_total["column_bytes"],
                "created": {"rows": -head_total["created"]["rows"], "bytes": -head_total["created"]["bytes"], "column_bytes": -head_total["created"]["column_bytes"]},
                "updated": {"rows": -head_total["updated"]["rows"], "bytes": -head_total["updated"]["bytes"], "column_bytes": -head_total["updated"]["column_bytes"]},
            }]),
            "head_rows": head_rows,
            "top_roots": top_roots,
            "orphan_rows": merge_metrics(orphan_metrics[day].values()),
        })

    connection.close()
    return {
        "indexes": indexes,
        "session_count": session_count,
        "scanned": scanned,
        "days": output_days,
        "base": base_result,
        "read_transactions": reads.summary(),
    }


def scan_pi(pi_root: Path, heads: list[dict], days: list[date]) -> dict:
    day_set = set(days)
    files = sorted((path for path in pi_root.rglob("*.jsonl") if path.is_file() and not path.is_symlink()), key=lambda p: str(p))
    entries = []
    parse_errors = 0
    unassigned_lines = 0
    unassigned_bytes = 0
    scan_started = time.perf_counter()

    for path in files:
        relative = path.relative_to(pi_root).as_posix()
        fallback_id = "file-" + hashlib.sha256(relative.encode("utf-8")).hexdigest()[:12]
        entry = {
            "internal_path": relative, "id": fallback_id,
            "file_bytes": None, "file_mtime_utc": None, "newest_line_utc": None,
            "days": {day: {"bytes": 0, "lines": 0} for day in days},
        }
        newest_line = None
        try:
            with path.open("rb") as stream:
                first = True
                for raw in stream:
                    try:
                        decoded = json.loads(raw)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        parse_errors += 1
                        unassigned_lines += 1
                        unassigned_bytes += len(raw)
                        first = False
                        continue
                    if first:
                        if isinstance(decoded, dict) and decoded.get("type") == "session" and isinstance(decoded.get("id"), str):
                            entry["id"] = decoded["id"]
                        first = False
                    timestamp = find_line_timestamp(decoded)
                    if timestamp is None:
                        unassigned_lines += 1
                        unassigned_bytes += len(raw)
                        continue
                    if newest_line is None or timestamp > newest_line:
                        newest_line = timestamp
                    day = timestamp.date()
                    if day in day_set:
                        entry["days"][day]["bytes"] += len(raw)
                        entry["days"][day]["lines"] += 1
        except OSError:
            parse_errors += 1
        try:
            file_stat = path.stat()
            entry["file_bytes"] = file_stat.st_size
            entry["file_mtime_utc"] = iso_utc_time(datetime.fromtimestamp(file_stat.st_mtime, timezone.utc))
        except OSError:
            parse_errors += 1
        if newest_line is not None:
            entry["newest_line_utc"] = iso_utc_time(newest_line)
        entries.append(entry)

    by_id: dict[str, list[dict]] = defaultdict(list)
    for entry in entries:
        by_id[entry["id"]].append(entry)
    for session_id, copies in by_id.items():
        copies.sort(key=lambda item: item["internal_path"])
        for index, entry in enumerate(copies, 1):
            entry["copy"] = index if len(copies) > 1 else None

    def newest_copies(copies: list[dict], field: str) -> set[int]:
        dated = [entry for entry in copies if entry.get(field) is not None]
        if not dated:
            return set()
        newest = max(entry[field] for entry in dated)
        return {entry["copy"] or 1 for entry in dated if entry[field] == newest}

    output_days = []
    for day in days:
        total_bytes = sum(entry["days"][day]["bytes"] for entry in entries)
        total_lines = sum(entry["days"][day]["lines"] for entry in entries)
        top_files = sorted(
            ({"id": entry["id"], "copy": entry["copy"], **entry["days"][day]} for entry in entries if entry["days"][day]["bytes"]),
            key=lambda item: (-item["bytes"], item["id"], item["copy"] or 0),
        )[:20]
        head_files = []
        for head in heads:
            copies = by_id.get(head["id"], [])
            newest_line_copies = newest_copies(copies, "newest_line_utc")
            newest_mtime_copies = newest_copies(copies, "file_mtime_utc")
            live_copies = newest_line_copies & newest_mtime_copies
            live_copy = next(iter(live_copies)) if len(live_copies) == 1 else None
            head_files.append({
                "name": head["name"], "id": head["id"],
                "files_found": len(copies),
                "newest_line_copies": sorted(newest_line_copies),
                "newest_mtime_copies": sorted(newest_mtime_copies),
                "live_copy": live_copy,
                "copies": [{
                    "copy": entry["copy"], "file_bytes": entry["file_bytes"],
                    "file_mtime_utc": entry["file_mtime_utc"],
                    "newest_line_utc": entry["newest_line_utc"],
                    "live_candidate": len(live_copies) == 1 and (entry["copy"] or 1) == live_copy,
                    **entry["days"][day],
                } for entry in copies],
                "bytes": sum(entry["days"][day]["bytes"] for entry in copies),
                "lines": sum(entry["days"][day]["lines"] for entry in copies),
            })
        output_days.append({
            "date": iso_day(day), "files": sum(1 for entry in entries if entry["days"][day]["lines"]),
            "lines": total_lines, "bytes": total_bytes,
            "top_files": top_files, "heads": head_files,
        })
    return {
        "files_scanned": len(files), "parse_errors": parse_errors,
        "unassigned_lines": unassigned_lines, "unassigned_bytes": unassigned_bytes,
        "elapsed_seconds": round(time.perf_counter() - scan_started, 3), "days": output_days,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path.home() / ".local/share/opencode/opencode.db")
    parser.add_argument("--pi-root", type=Path, default=Path.home() / ".pi/agent/sessions")
    parser.add_argument("--head-list", type=Path, default=DEFAULT_HEAD_LIST)
    parser.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--chunk-rows", type=int, default=512)
    parser.add_argument("--base-chunk-rows", type=int, default=128)
    parser.add_argument("--self-test", action="store_true", help="verify the checked-in Rust codec frame vector")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return
    if args.chunk_rows < 1 or args.base_chunk_rows < 1:
        parser.error("--chunk-rows and --base-chunk-rows must be positive")
    end_date = datetime.now(timezone.utc).date()
    start_date = args.start_date or (end_date - timedelta(days=7))
    days = [start_date + timedelta(days=offset) for offset in range(7)]
    opencode_heads, pi_heads = load_heads(args.head_list)
    started = time.perf_counter()
    result = {
        "window_utc": {"start_inclusive": iso_day(days[0]), "end_exclusive": iso_day(days[-1] + timedelta(days=1))},
        "head_counts": {"opencode": len(opencode_heads), "pi": len(pi_heads)},
        "opencode": db_measure(args.db, opencode_heads, days, args.chunk_rows, args.base_chunk_rows),
        "pi": scan_pi(args.pi_root, pi_heads, days),
    }
    result["elapsed_seconds"] = round(time.perf_counter() - started, 3)
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    main()
