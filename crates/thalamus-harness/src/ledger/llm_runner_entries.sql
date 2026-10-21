-- Refuse legacy content inside the migration transaction, before creating any tables.
-- Missing, malformed, or non-array history is not evidence of an empty transcript.
CREATE TEMP TABLE runner_legacy_guard (
    empty INTEGER CONSTRAINT "legacy development runner store requires explicit reset or offline conversion" CHECK (empty = 1)
);
INSERT INTO runner_legacy_guard
SELECT CASE WHEN json_valid(record) THEN
    CASE WHEN json_type(record, '$.history') = 'array'
              AND json_array_length(record, '$.history') = 0 THEN 1 ELSE 0 END
    ELSE 0 END
FROM harness_runner_session;
DROP TABLE runner_legacy_guard;

CREATE TABLE harness_runner_lineage (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    entry_count INTEGER NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    host_count INTEGER NOT NULL DEFAULT 0 CHECK (host_count >= 0 AND host_count <= entry_count),
    last_mid TEXT, last_assistant_ordinal INTEGER, latest_attributed_run TEXT,
    source_epoch TEXT, source_revision TEXT, source_cursor TEXT,
    tagged_through INTEGER, projection_through INTEGER,
    PRIMARY KEY (session_ref, lineage)
) WITHOUT ROWID;

-- Put the body last: catalog and secondary indexes contain only small projections.
-- SQLite stores large body payloads on overflow pages, not in secondary indexes.
CREATE TABLE harness_runner_entry (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    mid TEXT NOT NULL CHECK (length(mid) > 0), written_at INTEGER NOT NULL,
    role TEXT NOT NULL, parent_mid TEXT,
    origin TEXT NOT NULL CHECK (origin IN ('host', 'runner')),
    host_semantic_digest TEXT NOT NULL, entry_digest TEXT NOT NULL,
    run_id TEXT, delivered_as TEXT, anchor_mid TEXT,
    tag_rendered INTEGER NOT NULL CHECK (tag_rendered IN (0, 1)),
    raw_bytes INTEGER NOT NULL CHECK (raw_bytes > 0),
    raw TEXT NOT NULL CHECK (length(CAST(raw AS BLOB)) = raw_bytes),
    PRIMARY KEY (session_ref, lineage, ordinal)
) WITHOUT ROWID;
CREATE UNIQUE INDEX harness_runner_entry_mid ON harness_runner_entry(session_ref, lineage, mid);
CREATE INDEX harness_runner_entry_role ON harness_runner_entry(session_ref, lineage, role, ordinal);
CREATE INDEX harness_runner_entry_run ON harness_runner_entry(session_ref, lineage, run_id, ordinal);
CREATE INDEX harness_runner_entry_anchor ON harness_runner_entry(session_ref, lineage, anchor_mid, ordinal);

CREATE TABLE harness_runner_run_summary (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, run_id TEXT NOT NULL,
    state TEXT NOT NULL, start_ordinal INTEGER, last_entry_ordinal INTEGER,
    final_assistant_ordinal INTEGER, final_finish TEXT,
    completed_steps INTEGER NOT NULL DEFAULT 0 CHECK (completed_steps >= 0),
    usage TEXT NOT NULL, projection_through INTEGER,
    PRIMARY KEY (session_ref, lineage, run_id)
) WITHOUT ROWID;

-- Suppressions outlive runner lineages while the native message remains unchanged.
-- part_key is the runner's stable part key (OpenCode's native part id, prt_...).
-- The reserved '*' key denotes suppression of the entire native message.
CREATE TABLE harness_runner_crash_edit (
    session_ref TEXT NOT NULL, native_mid TEXT NOT NULL,
    part_key TEXT NOT NULL CHECK (length(part_key) > 0),
    transition_id TEXT NOT NULL, content_digest TEXT,
    PRIMARY KEY (session_ref, native_mid, part_key)
) WITHOUT ROWID;
CREATE INDEX harness_runner_crash_edit_transition ON harness_runner_crash_edit(session_ref, transition_id);
