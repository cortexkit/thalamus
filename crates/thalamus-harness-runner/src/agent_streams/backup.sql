CREATE TABLE harness_runner_head_backup (
    session_ref TEXT PRIMARY KEY NOT NULL,
    state TEXT,
    code TEXT,
    since_ms INTEGER,
    updated_at INTEGER NOT NULL,
    CHECK ((state IS NULL) = (since_ms IS NULL))
);
