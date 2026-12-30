CREATE TABLE personal_app_store (
    id TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    path TEXT NOT NULL,
    UNIQUE (harness, path)
);

CREATE TABLE personal_app_profile (
    id TEXT PRIMARY KEY NOT NULL,
    store_id TEXT NOT NULL REFERENCES personal_app_store(id),
    config_dir TEXT NOT NULL,
    UNIQUE (store_id, config_dir)
);

CREATE TABLE personal_app_epoch (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    last_epoch INTEGER NOT NULL
);
INSERT INTO personal_app_epoch VALUES (1, 0);

CREATE TABLE personal_app_chat (
    session TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    scope TEXT,
    last_used_ms INTEGER NOT NULL,
    file TEXT,
    fork_file TEXT,
    undone_to TEXT,
    temporary INTEGER NOT NULL CHECK (temporary IN (0, 1)),
    closing INTEGER NOT NULL DEFAULT 0 CHECK (closing IN (0, 1))
);
