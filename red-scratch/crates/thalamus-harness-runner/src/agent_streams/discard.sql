CREATE TABLE IF NOT EXISTS harness_runner_stream_discard (
    session_ref TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL,
    active_container TEXT,
    legacy_container TEXT,
    first_deleted_at_ms INTEGER,
    confirmed INTEGER NOT NULL DEFAULT 0,
    due_at_ms INTEGER,
    failures INTEGER NOT NULL DEFAULT 0,
    warning TEXT
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS harness_runner_stream_discard_due
    ON harness_runner_stream_discard (due_at_ms) WHERE due_at_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_stream_discard_confirmed
    ON harness_runner_stream_discard (session_ref) WHERE confirmed = 1;
CREATE INDEX IF NOT EXISTS harness_runner_stream_discard_warning
    ON harness_runner_stream_discard (session_ref) WHERE warning IS NOT NULL;
