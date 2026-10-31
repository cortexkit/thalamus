-- The runner stops copying message content its harness already stores. A host message's
-- row keeps its identity, numbering, digests and size; its body is read back from the
-- harness's own store and checked against `entry_digest`. `raw` stays only on messages
-- the runner wrote itself that the harness never stores, and on messages not yet checked
-- against the harness (each is released once its check passes).
--
-- `served_unstripped` marks a message served before its profile's strip list was adopted
-- that already carried a listed member when the runner took it in: it keeps serving the
-- bytes it was served with, so a mid always stands for one set of served bytes.
CREATE TABLE harness_runner_entry_next (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    mid TEXT NOT NULL CHECK (length(mid) > 0), written_at INTEGER NOT NULL,
    role TEXT NOT NULL, parent_mid TEXT,
    origin TEXT NOT NULL CHECK (origin IN ('host', 'runner')),
    host_semantic_digest TEXT NOT NULL, entry_digest TEXT NOT NULL,
    run_id TEXT, delivered_as TEXT, anchor_mid TEXT,
    tag_rendered INTEGER NOT NULL CHECK (tag_rendered IN (0, 1)),
    served_unstripped INTEGER NOT NULL DEFAULT 0 CHECK (served_unstripped IN (0, 1)),
    raw_bytes INTEGER NOT NULL CHECK (raw_bytes > 0),
    raw TEXT CHECK (raw IS NULL OR length(CAST(raw AS BLOB)) = raw_bytes),
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
INSERT INTO harness_runner_entry_next
    (session_ref, lineage, ordinal, mid, written_at, role, parent_mid, origin,
     host_semantic_digest, entry_digest, run_id, delivered_as, anchor_mid, tag_rendered,
     served_unstripped, raw_bytes, raw)
SELECT session_ref, lineage, ordinal, mid, written_at, role, parent_mid, origin,
       host_semantic_digest, entry_digest, run_id, delivered_as, anchor_mid, tag_rendered,
       0, raw_bytes, raw
FROM harness_runner_entry;
DROP TABLE harness_runner_entry;
ALTER TABLE harness_runner_entry_next RENAME TO harness_runner_entry;
CREATE UNIQUE INDEX harness_runner_entry_mid ON harness_runner_entry(session_ref, lineage, mid);
CREATE INDEX harness_runner_entry_role ON harness_runner_entry(session_ref, lineage, role, ordinal);
CREATE INDEX harness_runner_entry_run ON harness_runner_entry(session_ref, lineage, run_id, ordinal);
CREATE INDEX harness_runner_entry_anchor ON harness_runner_entry(session_ref, lineage, anchor_mid, ordinal);
CREATE INDEX harness_runner_entry_held ON harness_runner_entry(session_ref, lineage, ordinal) WHERE raw IS NOT NULL;

-- A descriptors read rebuilds the described message from the message itself: the
-- record keeps the references computed at intake (digests and sizes, never the payload;
-- a text reference's head is cut again from the message on read) instead of a described
-- copy. Records written before this version are renamed aside; the module converts each
-- to the new form at start-up and then drops the old table.
ALTER TABLE harness_runner_entry_media RENAME TO harness_runner_entry_media_legacy;
CREATE TABLE harness_runner_entry_media (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    digest TEXT NOT NULL, parts TEXT NOT NULL, payloads TEXT NOT NULL,
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;

-- Where a session's messages live in its harness's own store: the harness, and a
-- harness-defined locator (for OpenCode, its database file and native session id).
CREATE TABLE harness_runner_content_source (
    session_ref TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    locator TEXT NOT NULL
) WITHOUT ROWID;
