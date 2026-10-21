CREATE TABLE hb_scan_state(key TEXT PRIMARY KEY, data TEXT NOT NULL);
CREATE TABLE hb_scan_owner(session TEXT NOT NULL,ref TEXT NOT NULL,PRIMARY KEY(session,ref));
CREATE TABLE hb_scan_row(ref TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,rowid_value INTEGER NOT NULL,updated INTEGER NOT NULL,owner TEXT NOT NULL,message TEXT NOT NULL,created INTEGER NOT NULL,hot INTEGER NOT NULL DEFAULT 0,read_at INTEGER NOT NULL DEFAULT 0,hot_until INTEGER NOT NULL DEFAULT 0,seen INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(ref,table_name,row_key));
-- These indexes belong only to the module store, never OpenCode's database.
-- Excluding cold rows keeps hot lookups independent of conversation history.
CREATE INDEX hb_scan_hot ON hb_scan_row(ref,hot,owner) WHERE hot>0;
CREATE TABLE hb_scan_dirty(ref TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,PRIMARY KEY(ref,table_name,row_key));
CREATE TABLE hb_scan_delta(token TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,hash TEXT,PRIMARY KEY(token,table_name,row_key));
CREATE TABLE hb_scan_cut(token TEXT PRIMARY KEY);
CREATE INDEX hb_scan_message ON hb_scan_row(ref,table_name,message,hot) WHERE hot>0;
CREATE INDEX hb_scan_recent_user ON hb_scan_row(ref,hot_until) WHERE table_name='message' AND hot=2;
CREATE INDEX hb_scan_owner_ref ON hb_scan_owner(ref,session);
CREATE INDEX oc_agent_unrepaired ON oc_agent_bundle(ref,json_extract(bundle,'$.stream.length') DESC) WHERE json_extract(bundle,'$.aborted')=1 AND COALESCE(json_extract(bundle,'$.repaired'),0)=0;
