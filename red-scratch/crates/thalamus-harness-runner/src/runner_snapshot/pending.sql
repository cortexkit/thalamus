CREATE TABLE IF NOT EXISTS harness_runner_pending_import (
    session_ref TEXT PRIMARY KEY NOT NULL,
    snapshot BLOB NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS harness_runner_imported_display (
    session_ref TEXT NOT NULL,
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, kind, id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS harness_runner_imported_media (
    session_ref TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    mids TEXT NOT NULL,
    mime TEXT NOT NULL,
    size INTEGER NOT NULL,
    content BLOB NOT NULL,
    PRIMARY KEY (session_ref, sha256)
) WITHOUT ROWID;
