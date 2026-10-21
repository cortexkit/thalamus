-- Version 3 still allowed the legacy writer. Never silently discard its content.
CREATE TEMP TABLE runner_authority_guard (
    empty INTEGER CONSTRAINT "legacy development runner store requires explicit reset or offline conversion" CHECK (empty = 1)
);
INSERT INTO runner_authority_guard
SELECT CASE WHEN json_valid(record) AND
    (json_type(record, '$.history') IS NULL OR (json_type(record, '$.history') = 'array' AND json_array_length(record, '$.history') = 0)) AND
    (json_type(record, '$.crash_edits') IS NULL OR (json_type(record, '$.crash_edits') = 'array' AND json_array_length(record, '$.crash_edits') = 0))
    THEN 1 ELSE 0 END FROM harness_runner_session;
DROP TABLE runner_authority_guard;
UPDATE harness_runner_session SET record=json_remove(record, '$.history', '$.written_at', '$.observed_rows', '$.crash_edits');
INSERT OR IGNORE INTO harness_runner_lineage(session_ref,lineage)
    SELECT session_ref,json_extract(record,'$.lineage') FROM harness_runner_session;

-- The API addresses parts by wire position. Native IDs track identity when positions change.
CREATE TABLE harness_runner_entry_part (
    session_ref TEXT NOT NULL, lineage TEXT NOT NULL, mid TEXT NOT NULL,
    wire_part INTEGER NOT NULL, native_id TEXT NOT NULL, native_position INTEGER NOT NULL,
    content_digest TEXT NOT NULL,
    PRIMARY KEY(session_ref,lineage,mid,native_id),
    UNIQUE(session_ref,lineage,mid,wire_part)
) WITHOUT ROWID;
CREATE TABLE harness_runner_transition (
    session_ref TEXT NOT NULL, old_lineage TEXT NOT NULL, new_lineage TEXT NOT NULL,
    prefix_count INTEGER NOT NULL, completed INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(session_ref,new_lineage)
) WITHOUT ROWID;
CREATE TABLE harness_runner_landing_intent (
    session_ref TEXT NOT NULL, send_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(session_ref,send_id)
) WITHOUT ROWID;
ALTER TABLE harness_runner_crash_edit ADD COLUMN native_position INTEGER;
