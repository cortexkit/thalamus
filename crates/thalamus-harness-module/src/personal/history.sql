CREATE TABLE personal_app_absent (
    session TEXT PRIMARY KEY NOT NULL,
    harness TEXT NOT NULL,
    store_id TEXT NOT NULL REFERENCES personal_app_store(id),
    first_missing_ms INTEGER NOT NULL,
    reported INTEGER NOT NULL DEFAULT 0 CHECK (reported IN (0, 1))
);
CREATE INDEX personal_app_absent_by_store ON personal_app_absent(store_id, session);

CREATE TABLE personal_app_fork (
    session TEXT PRIMARY KEY NOT NULL,
    origin TEXT NOT NULL,
    boundary_mid TEXT,
    inclusive INTEGER NOT NULL CHECK (inclusive IN (0, 1)),
    checked INTEGER NOT NULL DEFAULT 0 CHECK (checked IN (0, 1)),
    forked_from TEXT
);

CREATE TABLE personal_app_side (
    session TEXT PRIMARY KEY NOT NULL,
    first_request TEXT NOT NULL
);
