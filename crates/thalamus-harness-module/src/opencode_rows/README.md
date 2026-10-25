# OpenCode 1 row logs

This self-contained engine exports only `session`, `message`, `part` and `todo`.
It opens the explicitly configured database read-only, in a single read
transaction. There is no discovery from HOME. The harness's `agent-data/v1`
participant uses this engine for `opencode-session` refs only when the optional
`opencode_rows` block is present in `THALAMUS_HARNESS_CONFIG`:

```json
{"opencode_rows":{"database":"/explicit/path/opencode.db","server_url":"http://127.0.0.1:12345","busy_timeout_ms":1000}}
```

These settings accompany the module's existing launch settings. An absent block
leaves the existing ledger/external-file participant byte-identical and creates
no row-engine tables. This adapter is for OpenCode 1, not OpenCode 2.
An already-exported ledger-only stream cannot switch framing in place: prepare
refuses `not_exportable` before appending or preparing native rows. There is no
automatic conversion of existing external-only stream history.

## Compatibility

`format = opencode-v1-rows:1:<schema digest>`. The digest is SHA-256 over column
definitions from `PRAGMA table_info`, in the fixed table order above and each
table's column order. Its versioned canonical binary encoding is documented in
`scan.rs::schema_format`: names, declared types, not-null flags, exact SQL defaults
and primary-key positions are all included. Extra tables and migrations are not.

Equality is the compatibility rule. A move between OpenCode installs whose four
shipped tables differ in columns refuses with `incompatible_version` by design.
The digest covers **columns only**, not the JSON shapes inside `message.data` and
`part.data`, which within OpenCode 1.x only gain optional fields. JSON text is
preserved byte-for-byte, not normalized or projected onto a known payload schema.
This relies on optional-field-only JSON evolution within OpenCode 1.x; the engine
does not check payload-level compatibility. Added optional fields are transported
unchanged rather than interpreted or discarded.

Each cut also carries `source_version`, taken from the newest session row in the
exported descendant closure by `(time_created, id)`, or `unknown`. It is for
tracing only: it is never compared for compatibility and cannot cause refusal.

## Transport and durability

Wire version 1 starts with `OCROWS\0\x01`. A cut header and each row/tombstone are
separate JSON frames, each prefixed by its byte length as a big-endian u64.
Transport chunks can split frames at any byte, including inside a multi-megabyte
row. A cut always ends between frames. `Segment` exposes a file, byte length and
SHA-256 digest over the entire segment. Row hashes use the separate canonical
storage-class encoding in `codec.rs::row_hash`, preserving exact JSON text.

`prepare` streams rows and stores pending hashes in the harness's existing
`cortexkit-store` database under the `harness_opencode_rows` migration namespace.
Only `commit` replaces the authoritative cut index; `abort` removes preparation
state. A stale preparation cannot overwrite a newer committed cut. The caller
owns segment file cleanup. An interrupted write may leave a partial file but
cannot replace the previous index.

The committed cut (`oc_rows_cut`), preparations and their pending hashes stay
in the module store. The per-row hashes of the last committed cut
(`oc_rows_hash`) and head backup's scan tables live in `scan.db` beside it, a
cache Engram does not back up. A cut commit writes the store first and
`scan.db` second, and the hashes are used only while `scan.db` records the
store's current cut for that reference; otherwise preparation refuses with
`backup_baseline_missing`. When Engram's copy of the stream reaches past the
store's end (a store restored from an older copy), head backup verifies and
adopts Engram's copy instead and forgets the row history (`head_backup/recovery.rs`).
`scan_file.rs` describes the ordering, when the file
is discarded, and the one-time move of these tables out of the store, which
runs after the module starts serving and holds head backup and agent-data
operations until it finishes.

`stage` validates lengths, framing, row hashes and the segment digest while
folding to a unique SQLite file next to the module store. Incremental staging
extends a verified previous fold without modifying that fold. `commit_staged`
explicitly confirms the receiver index; neither operation writes OpenCode rows.
Memory is bounded by page caches and a single row/frame, not session size.

The participant pairs each segment with its small per-session harness ledger
snapshot in a cumulative, file-backed `OCMOVE\0\x01` stream on
`reserved:thalamus-harness`. Each frame is a u64be header length, a JSON header
(cut, segment length and digest, ledger snapshot bytes), then the raw segment.
The prepared digest and endOffset cover the **entire stream prefix**, not just
the last row segment. The engine's offsets remain internal row-log offsets.
Aborted frames can remain in append-only history; only the final cut's linked
ancestry is folded. Transfer uses `admit_source` and `read_to`, capped at 1 MiB
per door page, and validates the sealed digest before opening a staged fold.

OpenCode needs no external transcript copy: its prepared external list is empty
and `frozen:false`. The participant still advertises aggregate `external:true`
because Pi and Claude Code retain their external-file workflow. The module's
own receipts, steers and session record move with the native rows.

A first move of a large session is a **multi-GB transfer**, not a metadata
handoff. Budget several GB of source logs, receiver staging, database/WAL space,
and thousands of door calls. Incremental logs carry changed/deleted rows only,
but change detection still scans the whole closure and prefix verification and
folding still revisit cumulative history. There is no log compaction in v1.

## Busy and release

Busy checks use `/session/status?directory=...` and the newest assistant message
per session in the descendant closure. A completion timestamp, `finish` or an
`error` marks that message complete. When the server is reachable, its status map
is authoritative: a closure absent from the map is `idle`, even with an unfinished
stored turn. In that case `BusyResult.reason` is `open_turn_residue`, an advisory
detail that does not block moving the session; OpenCode continues the turn on its
next prompt. If status is unavailable, an unfinished stored turn is conservatively
`busy`, while no unfinished turn means `unknown`, never idle. These observations
do not exclude a new prompt and are not safe admission for activation.

Release first records a durable `(ref, holder, cutId)` tombstone in the module
store, then sends an archive PATCH to the explicitly configured server URL.
It always reports `enforced: false`. In v1, `GET /session` still lists archived
sessions; only `/experimental/session` hides them by default, and v1 has no HTTP
unarchive. Archive does not stop prompts. A confirmed archive is not sent again;
a failed or ambiguous network call may retry the idempotent PATCH.

## Stopped-receiver activation only

Stop OpenCode and close other connections to the configured database before
activation. The adapter never stops or restarts the server itself. An answering
configured server URL refuses admission early. SQLite supplies the writer gate:
the receiver opens with foreign keys on, `PRAGMA locking_mode=EXCLUSIVE`, a busy
timeout capped at 500 ms, and `BEGIN EXCLUSIVE`. In WAL mode, plain
`BEGIN EXCLUSIVE` alone would allow an idle connection to remain attached;
exclusive locking mode requires those connections to close too.

SQLite's lock covers every process, including other users' processes, without
enumerating open files or depending on process-visibility permissions. The same
connection holds it throughout re-verification, installation and commit, then
closes. A newly launching OpenCode waits or fails to attach instead of interleaving
with activation. Live activation is unsupported: stop the receiver and restart
or refetch clients afterward because direct SQL emits no OpenCode events.

Before taking the lock, the receiver validates the incoming fold (the latest
received rows) and materializes its rows in a disposable SQLite file with no
column affinity or constraints. Inside the exclusive transaction it re-checks
schema, project presence, cut and local row hashes. It deletes todos, parts,
messages and child-before-root sessions, then inserts root-before-child
sessions, messages, parts and todos through `INSERT … SELECT` from the attached
file. The receiver still enforces its own constraints and triggers. The
temporary file is removed on success or failure.
All moved sessions have `time_archived` cleared. A missing receiver `project`
row refuses before changing content: open the project in OpenCode on this Mac
once, then stop it and retry. Project rows are never created by the adapter.

An open writer or answering server returns typed `busy` on `activate`, preserving
the `imported` step and staged fold. A changed local row returns `local_advanced`.
If the process crashes after the OpenCode commit but before recording activation
in the module store, retry compares installed rows with the fold and confirms the
cut without deleting/reinstalling already-equal rows. The two databases do not
share a transaction; per-ref retries recover a partially activated multi-ref move.

**Large-session activation is a maintenance window.** OpenCode's boot-time
SQLite busy timeout is 5 s, after which a concurrent server/TUI launch fails
without retrying; restart after activation finishes (there is no data
corruption). Three release runs on an M5 Max Mac with 400k parts / 2 GB of
payload measured exclusive windows of 44.56–48.52 s on an empty receiver and
89.29–125.79 s when replacing a previous version without staging. Staging native
rows in an attached temporary file before locking reduced these to
10.13–14.90 s and 48.90–60.48 s respectively, still well over 5 s. Keep OpenCode
stopped until activation finishes. The existing `agent_data.status` operation reports
the cut's transient state as `unavailable`, with **"activation in progress:
don't start OpenCode on this database until it finishes"**, without waiting for
the ledger mutex; it resumes reporting the durable step after success or
failure. This uses the existing error contract, not a new operation or a new
durable step. The ignored `opencode_rows::tests::timing::activation_lock_window`
test reproduces the measurements with disposable databases in a release build.

No lease table or `.session-locks` path is read, cleared or required. Neither
event journals nor any other per-machine OpenCode state is shipped. Paths and
stored JSON remain unchanged. Snapshot and patch parts still point at the source
snapshot store: **they cannot revert on the receiver**. Restart/refetch clients
after activation; direct SQL emits no OpenCode events.
