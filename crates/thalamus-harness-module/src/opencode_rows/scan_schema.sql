-- scan.db: head backup's rebuildable scan cache, kept beside store.db so the
-- nightly whole-file backup of store.db does not carry it. Every table here can
-- be discarded; a stream whose hash index is lost refuses to continue rather
-- than guessing (see scan_file.rs).
CREATE TABLE scan_meta(key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL);
CREATE TABLE hb_scan_state(key TEXT PRIMARY KEY, data TEXT NOT NULL);
CREATE TABLE hb_scan_owner(session TEXT NOT NULL,ref TEXT NOT NULL,PRIMARY KEY(session,ref));
CREATE TABLE hb_scan_row(ref TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,rowid_value INTEGER NOT NULL,updated INTEGER NOT NULL,owner TEXT NOT NULL,message TEXT NOT NULL,created INTEGER NOT NULL,hot INTEGER NOT NULL DEFAULT 0,read_at INTEGER NOT NULL DEFAULT 0,hot_until INTEGER NOT NULL DEFAULT 0,seen INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(ref,table_name,row_key));
CREATE TABLE hb_scan_dirty(ref TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,PRIMARY KEY(ref,table_name,row_key));
CREATE TABLE hb_scan_delta(token TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,hash TEXT,PRIMARY KEY(token,table_name,row_key));
-- A prepared incremental cut. Its reference and base cut let a restart finish
-- applying the delta when store.db committed the cut but this file did not.
CREATE TABLE hb_scan_cut(token TEXT PRIMARY KEY NOT NULL, ref TEXT NOT NULL, base_cut TEXT);
CREATE TABLE oc_rows_hash (
    ref TEXT NOT NULL,
    table_name TEXT NOT NULL,
    row_key TEXT NOT NULL,
    hash TEXT NOT NULL,
    PRIMARY KEY(ref, table_name, row_key)
) WITHOUT ROWID;
-- The committed cut (store.db's oc_rows_cut.cut_id) that a reference's
-- oc_rows_hash rows describe. Hashes are trusted only while this equals the
-- store's cut.
CREATE TABLE oc_rows_hash_cut(ref TEXT PRIMARY KEY NOT NULL, cut_id TEXT NOT NULL);
