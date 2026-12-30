CREATE TABLE harness_runner_head_backup (
    session_ref TEXT PRIMARY KEY NOT NULL,
    state TEXT,
    code TEXT,
    since_ms INTEGER,
    updated_at INTEGER NOT NULL,
    waiting_since_ms INTEGER,
    waiting_end INTEGER,
    CHECK ((state IS NULL) = (since_ms IS NULL)),
    CHECK ((waiting_since_ms IS NULL) = (waiting_end IS NULL))
);
