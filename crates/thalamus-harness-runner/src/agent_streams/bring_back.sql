CREATE TABLE IF NOT EXISTS harness_runner_bring_back (
    session_ref TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    used_at_ms INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    due_at_ms INTEGER NOT NULL DEFAULT 0,
    code TEXT,
    reason TEXT
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS harness_runner_bring_back_owed (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);
CREATE TABLE IF NOT EXISTS harness_runner_stream_version (
    session_ref TEXT PRIMARY KEY,
    stream_end INTEGER NOT NULL,
    version TEXT NOT NULL
) WITHOUT ROWID;
