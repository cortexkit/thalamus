# OpenCode 1 row logs

This self-contained engine exports only `session`, `message`, `part` and `todo`.
It opens the explicitly configured database read-only, in a single read
transaction. There is no discovery from HOME, no agent-data dispatch wiring and
no activation. An absent configuration leaves the engine unavailable without
preventing the harness from starting.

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

`stage` validates lengths, framing, row hashes and the segment digest while
folding to a unique SQLite file next to the module store. Incremental staging
extends a verified previous fold without modifying that fold. `commit_staged`
explicitly confirms the receiver index; neither operation writes OpenCode rows.
Memory is bounded by page caches and a single row/frame, not session size.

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

## Future activation

`Staged::visit` iterates by `(table_name, row_key)`, not foreign-key insertion
order. A future activation implementation must insert sessions first (roots
before children), then messages, parts and todos, and delete in reverse order.
It must also ensure that each `session.project_id` references an existing receiver
project row. Staging preserves those columns unchanged; it does not create
projects or install session rows.
