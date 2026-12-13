CREATE TABLE IF NOT EXISTS harness_runner_move_stream (
        session_ref TEXT PRIMARY KEY,
        container TEXT NOT NULL CHECK(container = session_ref),
        harness TEXT NOT NULL,
        native_session TEXT NOT NULL,
        host_version TEXT NOT NULL,
        stream_end INTEGER NOT NULL,
        hash_state TEXT NOT NULL,
        position TEXT NOT NULL,
        unconfirmed TEXT NOT NULL,
        partial TEXT,
        retention TEXT,
        cloud_end INTEGER NOT NULL,
        covered INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        first_fill_end INTEGER
    ) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS harness_runner_move_stream_id (
        session_ref TEXT NOT NULL,
        record_id TEXT NOT NULL,
        bytes INTEGER NOT NULL,
        digest TEXT NOT NULL,
        put_at INTEGER NOT NULL,
        removed_at INTEGER,
        PRIMARY KEY(session_ref, record_id)
    ) WITHOUT ROWID;
