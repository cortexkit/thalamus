# Head-session backup growth probe

`measure.py` estimates incremental backup growth and the one-time base copy for
OpenCode and Pi. It does not print session messages, JSONL content, or source
paths.

Run it from the repository root (or invoke it by absolute path):

```sh
python3 probes/head-backup-growth/measure.py --start-date 2026-10-13
```

The default window is the preceding seven complete UTC days. The default head
list is `.cortexkit/internal-docs/research/heads-2026-10-20.txt`; the database
and Pi session directory default to their standard locations under the current
user's home directory. Optional `--db`, `--pi-root`, and `--head-list` arguments
can point to other read-only input copies.

OpenCode is opened with SQLite URI `mode=ro` and `query_only=ON`. For incremental
growth and the all-row base size, the script reads the live `session`, `message`,
`part`, and `todo` tables in bounded `rowid` ranges, one read transaction per
range. The base scan uses `--base-chunk-rows` (default 128) and includes every
current row regardless of timestamp. Its share denominator is all framed rows
from these four row-log tables, not the physical SQLite file size.
The row-byte estimator ports the exact OpenCode row-log codec: storage-class
cells, the canonical row hash, the table/key/hash/row JSON record, and its
8-byte big-endian frame prefix. A self-test compares a complete synthetic frame
and row hash byte-for-byte with output from the Rust `write_frame` encoder in
`crates/thalamus-harness-module/src/opencode_rows/codec.rs`. Output reports these framed bytes and raw cell-payload bytes separately.
The raw figure counts text/blob payload length, 8 bytes per integer/real, and zero
for NULL; it excludes column names, JSON/type wrappers, keys, hashes and framing.
JSON text columns are passed through as text values, not parsed as OpenCode
payloads. Per-segment magic and cut-header bytes are excluded because the number
of idle segments is not observable from this snapshot.

Pi JSONL files are mapped to session IDs from each file's first `type: session`
header record. Each Pi line is assigned its exact raw length (including its
line ending, if present) to the UTC day in its top-level timestamp. The script
also reports the current whole-file size, modification time, and newest line
timestamp for head files. If a session ID occurs in more than one JSONL file,
output keeps the file instances separate as `copy 1`, `copy 2`, etc.; the paths
themselves are never emitted.

This is a snapshot-based estimate, not a historical change log. SQLite exposes
only the currently stored row and its latest `time_updated`: repeated updates
within a day cannot be counted, and a row changed again later is attributed to
its latest update day. Rows deleted before measurement leave no row or tombstone
to count. Reads are individually short but not one globally consistent snapshot
while the live server continues writing. For Pi, lines without a parseable
line-level timestamp are reported as unassigned and excluded from dated totals.

## Compression

`compress.py` measures how well those records compress the way Engram stores them:
Engram's session door takes at most 1 MiB per call and seals each admitted chunk with
zstd level 12 before encrypting it. The probe encodes each head's records with the
same encoder as `measure.py`, cuts each head's stream into chunks, compresses every
chunk on its own with the `zstd` command-line tool, and prints raw and compressed
bytes. It measures the whole current history of the chosen heads (the first backup)
and one UTC day of every listed head's created or updated rows (a day of incremental
backups). Records stay in memory and are piped to `zstd`; nothing is written to disk.
It reads OpenCode the same read-only, short-transaction way.

```sh
python3 probes/head-backup-growth/compress.py \
  --db ~/.local/share/opencode/opencode.db \
  --heads .cortexkit/internal-docs/research/heads-2026-10-20.txt \
  --base-heads MC,ALF,AFT --growth-day 2026-10-18 \
  --chunk-bytes 1048576 131072 \
  --pi-files <Pi session files to measure whole>
```

Within a stream, rows follow table order and rowid order; the real exporter orders
each table by `(time_created, id)`, which can move the ratio slightly. The `zstd`
command line adds a small frame header per chunk, so Engram's library-sealed chunks
may differ by a few bytes each.
