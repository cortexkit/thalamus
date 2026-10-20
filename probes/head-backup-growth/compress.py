#!/usr/bin/env python3
"""Measure how well head-session backup records compress the way Engram stores them.

Engram's session door accepts at most 1 MiB per call and seals each admitted chunk
with zstd level 12 before encrypting it. This probe builds the real row-log records
(encoded exactly as measure.py encodes them) for chosen heads, cuts each head's
stream into fixed-size chunks, compresses every chunk on its own with the zstd
command-line tool, and reports the ratio. Records are held only in memory and piped
to zstd; nothing is written to disk.

Two kinds of stream are measured:
- base: each chosen head's whole current history, as the first backup would send it;
- growth: each listed head's rows created or updated on one UTC day, one stream per
  head, as a day of incremental backups would send it.

Read-only: OpenCode's database is opened with mode=ro and read in short rowid-range
transactions, as in measure.py. Within a stream, rows follow table order (session,
message, part, todo) and rowid order; the real exporter orders each table by
(time_created, id), which can move the ratio slightly.
"""

from __future__ import annotations

import argparse
import sqlite3
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import measure  # noqa: E402  (shares the exact record encoder and read helpers)


class Chunker:
    """Cut one stream into fixed-size chunks and compress each chunk on its own."""

    def __init__(self, chunk_bytes: int, level: int):
        self.chunk_bytes = chunk_bytes
        self.level = level
        self.pending = bytearray()
        self.raw = 0
        self.compressed = 0
        self.chunks = 0

    def add(self, data: bytes) -> None:
        self.pending += data
        while len(self.pending) >= self.chunk_bytes:
            self._seal(bytes(self.pending[: self.chunk_bytes]))
            del self.pending[: self.chunk_bytes]

    def finish(self) -> None:
        if self.pending:
            self._seal(bytes(self.pending))
            self.pending.clear()

    def _seal(self, chunk: bytes) -> None:
        sealed = subprocess.run(
            ["zstd", f"-{self.level}", "-q", "-c", "--no-progress"],
            input=chunk,
            stdout=subprocess.PIPE,
            check=True,
        ).stdout
        self.raw += len(chunk)
        self.compressed += len(sealed)
        self.chunks += 1


def day_bounds(day: date) -> tuple[int, int]:
    start = int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp() * 1000)
    return start, start + 86_400_000


def row_in_day(row: dict, start_ms: int, end_ms: int) -> bool:
    created = row.get("time_created")
    updated = row.get("time_updated")
    if isinstance(created, int) and start_ms <= created < end_ms:
        return True
    return (
        isinstance(created, int)
        and created < start_ms
        and isinstance(updated, int)
        and start_ms <= updated < end_ms
    )


def ratio(raw: int, compressed: int) -> str:
    return f"{raw / compressed:.2f}x" if compressed else "n/a"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", type=Path, required=True, help="OpenCode database (opened read-only)")
    parser.add_argument("--heads", type=Path, required=True, help="head list: NAME harness session_id per line")
    parser.add_argument("--base-heads", default="MC,ALF,AFT", help="heads whose whole history is measured")
    parser.add_argument("--growth-day", type=date.fromisoformat, required=True, help="UTC day for the growth stream")
    parser.add_argument("--chunk-bytes", type=int, nargs="+", default=[1_048_576])
    parser.add_argument("--level", type=int, default=12)
    parser.add_argument("--chunk-rows", type=int, default=128)
    parser.add_argument("--pi-files", type=Path, nargs="*", default=[], help="Pi session files, measured whole")
    args = parser.parse_args()

    started = time.monotonic()
    opencode_heads, _ = measure.load_heads(args.heads)
    root_names = {head["id"]: head["name"] for head in opencode_heads}
    base_names = {name.strip() for name in args.base_heads.split(",") if name.strip()}
    start_ms, end_ms = day_bounds(args.growth_day)

    connection = sqlite3.connect("file:" + args.db.as_posix() + "?mode=ro", uri=True, timeout=1.0, isolation_level=None)
    connection.text_factory = measure.sqlite_text_factory
    connection.execute("PRAGMA query_only=ON")
    reads = measure.Reads(connection)
    columns_by_table = {
        table: [row[1] for row in reads.rows("schema", f'PRAGMA table_info("{table}")')]
        for table in measure.TABLES
    }
    roots, _ = measure.root_map(reads, args.chunk_rows)

    def chunkers() -> dict[int, Chunker]:
        return {size: Chunker(size, args.level) for size in args.chunk_bytes}

    base = {name: chunkers() for name in sorted(base_names)}
    growth: dict[str, dict[int, Chunker]] = {}

    for table in measure.TABLES:
        columns = columns_by_table[table]
        select = ", ".join('"' + name.replace('"', '""') + '"' for name in columns)
        maximum = int(reads.scalar("max-rowid", f'SELECT COALESCE(MAX(rowid), 0) FROM "{table}"') or 0)
        for first in range(1, maximum + 1, args.chunk_rows):
            rows = reads.rows(
                "rows",
                f'SELECT {select} FROM "{table}" WHERE rowid >= ? AND rowid < ? ORDER BY rowid',
                (first, first + args.chunk_rows),
            )
            for values in rows:
                row = dict(zip(columns, values))
                session_id = row.get("id") if table == "session" else row.get("session_id")
                name = root_names.get(roots.get(str(session_id))) if session_id is not None else None
                if name is None:
                    continue
                in_base = name in base
                in_growth = row_in_day(row, start_ms, end_ms)
                if not (in_base or in_growth):
                    continue
                frame, _ = measure.encode_row_frame(table, columns, values)
                if in_base:
                    for chunker in base[name].values():
                        chunker.add(frame)
                if in_growth:
                    for chunker in growth.setdefault(name, chunkers()).values():
                        chunker.add(frame)

    pi = {path.name: chunkers() for path in args.pi_files}
    for path in args.pi_files:
        with path.open("rb") as handle:
            while block := handle.read(1 << 20):
                for chunker in pi[path.name].values():
                    chunker.add(block)

    for group in (*base.values(), *growth.values(), *pi.values()):
        for chunker in group.values():
            chunker.finish()

    print(f"zstd level {args.level}; each chunk compressed on its own")
    for size in args.chunk_bytes:
        print(f"\n## chunk size {size:,} bytes")
        print("\n| Stream | Raw bytes | Chunks | zstd bytes | Ratio |\n|---|---:|---:|---:|---:|")
        for name, group in base.items():
            c = group[size]
            print(f"| base {name} | {c.raw:,} | {c.chunks:,} | {c.compressed:,} | {ratio(c.raw, c.compressed)} |")
        raw = sum(group[size].raw for group in growth.values())
        comp = sum(group[size].compressed for group in growth.values())
        chunks = sum(group[size].chunks for group in growth.values())
        print(f"| growth {args.growth_day} ({len(growth)} heads, one stream each) | {raw:,} | {chunks:,} | {comp:,} | {ratio(raw, comp)} |")
        for name, group in pi.items():
            c = group[size]
            print(f"| Pi file {name[:24]}… | {c.raw:,} | {c.chunks:,} | {c.compressed:,} | {ratio(c.raw, c.compressed)} |")
    longest = max((max(values) for values in reads.durations.values()), default=0.0)
    print(f"\nlongest read transaction {longest:.3f} ms; total {time.monotonic() - started:.1f} s")


if __name__ == "__main__":
    main()
