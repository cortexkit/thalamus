CREATE TABLE oc_rows_cut (
    ref TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL,
    end_offset INTEGER NOT NULL,
    format TEXT NOT NULL
);
CREATE TABLE oc_rows_hash (
    ref TEXT NOT NULL,
    table_name TEXT NOT NULL,
    row_key TEXT NOT NULL,
    hash TEXT NOT NULL,
    PRIMARY KEY(ref, table_name, row_key)
) WITHOUT ROWID;
CREATE TABLE oc_rows_prepare (
    token TEXT PRIMARY KEY NOT NULL,
    ref TEXT NOT NULL,
    cut_id TEXT NOT NULL,
    base_cut TEXT,
    end_offset INTEGER NOT NULL,
    format TEXT NOT NULL,
    path TEXT NOT NULL,
    length INTEGER NOT NULL,
    sha256 TEXT NOT NULL
);
CREATE TABLE oc_rows_pending (
    token TEXT NOT NULL,
    table_name TEXT NOT NULL,
    row_key TEXT NOT NULL,
    hash TEXT NOT NULL,
    PRIMARY KEY(token, table_name, row_key)
) WITHOUT ROWID;
CREATE TABLE oc_rows_release (
    ref TEXT NOT NULL,
    holder TEXT NOT NULL,
    cut_id TEXT NOT NULL,
    archived INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(ref, holder, cut_id)
) WITHOUT ROWID;
