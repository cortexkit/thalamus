PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE cortexkit_owner (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                module_id TEXT NOT NULL,
                storage_namespace TEXT NOT NULL
             );
INSERT INTO cortexkit_owner VALUES(1,'thalamus-harness','thalamus-harness');
CREATE TABLE cortexkit_schema_version (namespace TEXT NOT NULL, version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL, PRIMARY KEY (namespace, version));
INSERT INTO cortexkit_schema_version VALUES('harness_ledger',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_ledger',2,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_ledger',3,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_ledger',4,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_ledger',5,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_opencode_rows',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup_spool',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup_admission',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_opencode_agent_data',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup_receive',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup_policy',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup_scan',1,1792677096);
INSERT INTO cortexkit_schema_version VALUES('harness_head_backup_retention',1,1792677096);
CREATE TABLE harness_delivery (
    id TEXT PRIMARY KEY NOT NULL,
    session TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('accepted', 'handed_to_host', 'landed', 'not_sent', 'outcome_unknown')),
    receipt TEXT NOT NULL CHECK (json_extract(receipt, '$.state.state') = state),
    caller_namespace TEXT NOT NULL,
    caller_id TEXT NOT NULL,
    UNIQUE (caller_namespace, caller_id)
);
CREATE TABLE harness_outbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    recipient TEXT NOT NULL,
    receipt TEXT NOT NULL,
    resolution INTEGER NOT NULL CHECK (resolution IN (0, 1)),
    acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged IN (0, 1))
);
CREATE TABLE harness_provider_target (
    provider TEXT NOT NULL,
    session TEXT NOT NULL,
    scope TEXT NOT NULL,
    PRIMARY KEY (provider, session, scope)
);
CREATE TABLE harness_emulated_steer (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    delivery_id TEXT NOT NULL UNIQUE REFERENCES harness_delivery(id),
    session TEXT NOT NULL,
    host_sequence INTEGER NOT NULL,
    record TEXT NOT NULL
);
CREATE TABLE harness_callback_refusal (sequence INTEGER PRIMARY KEY REFERENCES harness_outbox(sequence), code TEXT NOT NULL, refused_at INTEGER NOT NULL);
CREATE TABLE harness_adapter_checkpoint (adapter TEXT NOT NULL, session TEXT NOT NULL, checkpoint TEXT NOT NULL, PRIMARY KEY(adapter, session));
CREATE TABLE harness_agent_session (
    session TEXT PRIMARY KEY NOT NULL,
    record TEXT NOT NULL,
    native_path TEXT,
    baseline BLOB
);
CREATE TABLE harness_agent_move (
    cut TEXT PRIMARY KEY NOT NULL,
    step TEXT NOT NULL,
    refs TEXT
);
CREATE TABLE harness_agent_reply (
    cut TEXT NOT NULL,
    op TEXT NOT NULL,
    request TEXT NOT NULL,
    reply TEXT NOT NULL,
    PRIMARY KEY (cut, op)
);
CREATE TABLE harness_agent_payload (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    payload BLOB NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE harness_agent_probe (
    cut TEXT NOT NULL,
    ref_kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    PRIMARY KEY (cut, ref_kind, ref)
);
CREATE TABLE harness_agent_fence (
    session TEXT PRIMARY KEY NOT NULL,
    cut TEXT NOT NULL,
    holder TEXT
);
CREATE TABLE harness_agent_swap (active INTEGER NOT NULL CHECK (active IN (0, 1)));
INSERT INTO harness_agent_swap VALUES(0);
CREATE TABLE oc_rows_cut (
    ref TEXT PRIMARY KEY NOT NULL,
    cut_id TEXT NOT NULL,
    end_offset INTEGER NOT NULL,
    format TEXT NOT NULL
);
INSERT INTO oc_rows_cut VALUES('42bc82f60dac4202db93d9476d9e573b','be079b03-8e1e-4323-a898-a9375aa938e8',3305,'opencode-v1-rows:1:545f1374247bb47aec1c3d964f734da04ca24038c61e426e8b9365572e9c9d67');
CREATE TABLE oc_rows_hash (
    ref TEXT NOT NULL,
    table_name TEXT NOT NULL,
    row_key TEXT NOT NULL,
    hash TEXT NOT NULL,
    PRIMARY KEY(ref, table_name, row_key)
) WITHOUT ROWID;
INSERT INTO oc_rows_hash VALUES('42bc82f60dac4202db93d9476d9e573b','message','msg-head','d717b092236e944f3d5692f47b99b3cbd683044590a4efb42aff14b039023b21');
INSERT INTO oc_rows_hash VALUES('42bc82f60dac4202db93d9476d9e573b','session','child','41f4e205148d664d7909d3efecb3ac0f602024fc7614b8c85d77e62fc3246e80');
INSERT INTO oc_rows_hash VALUES('42bc82f60dac4202db93d9476d9e573b','session','head','6570dcb9c66d49c3e24e81b0952c46bb9e4cfbe8f63dbf132426b0bc382e1b5d');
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
CREATE TABLE hs_spool(path TEXT PRIMARY KEY,base INTEGER NOT NULL,end INTEGER NOT NULL,durable TEXT NOT NULL,state TEXT NOT NULL);
INSERT INTO hs_spool VALUES('/motor-home/tmp/.tmpaGM6BY/opencode-97a58696-4bc2-4d15-8805-83ac7c2de505.suffix',4087,4087,'{"version":1,"h":[2309701291,2660805806,3135011200,2552398289,171051679,1358731171,73760918,2265923097],"hashed_len":4032,"tail":[101,95,99,114,101,97,116,101,100,34,58,123,34,73,110,116,101,103,101,114,34,58,49,125,44,34,116,105,109,101,95,117,112,100,97,116,101,100,34,58,123,34,73,110,116,101,103,101,114,34,58,50,125,125,125]}','{"version":1,"h":[2309701291,2660805806,3135011200,2552398289,171051679,1358731171,73760918,2265923097],"hashed_len":4032,"tail":[101,95,99,114,101,97,116,101,100,34,58,123,34,73,110,116,101,103,101,114,34,58,49,125,44,34,116,105,109,101,95,117,112,100,97,116,101,100,34,58,123,34,73,110,116,101,103,101,114,34,58,50,125,125,125]}');
CREATE TABLE hs_checkpoint(path TEXT NOT NULL,offset INTEGER NOT NULL,state TEXT NOT NULL,PRIMARY KEY(path,offset));
INSERT INTO hs_checkpoint VALUES('/motor-home/tmp/.tmpaGM6BY/opencode-97a58696-4bc2-4d15-8805-83ac7c2de505.suffix',4087,'{"version":1,"h":[2309701291,2660805806,3135011200,2552398289,171051679,1358731171,73760918,2265923097],"hashed_len":4032,"tail":[101,95,99,114,101,97,116,101,100,34,58,123,34,73,110,116,101,103,101,114,34,58,49,125,44,34,116,105,109,101,95,117,112,100,97,116,101,100,34,58,123,34,73,110,116,101,103,101,114,34,58,50,125,125,125]}');
CREATE TABLE hs_chunk(spool TEXT NOT NULL,start INTEGER NOT NULL,end INTEGER NOT NULL,file TEXT NOT NULL,PRIMARY KEY(spool,start));
CREATE TABLE hs_admit(path TEXT PRIMARY KEY,from_offset INTEGER NOT NULL,end_offset INTEGER NOT NULL,batch_end INTEGER NOT NULL,batch_digest TEXT NOT NULL);
CREATE TABLE oc_agent_bundle(cut TEXT NOT NULL,ref TEXT NOT NULL,bundle TEXT NOT NULL,PRIMARY KEY(cut,ref));
CREATE TABLE oc_agent_stream(ref TEXT PRIMARY KEY,segment TEXT NOT NULL);
INSERT INTO oc_agent_stream VALUES('42bc82f60dac4202db93d9476d9e573b','{"path":"/motor-home/tmp/.tmpaGM6BY/opencode-97a58696-4bc2-4d15-8805-83ac7c2de505.suffix","length":4087,"sha256":"4f07bbf112ee1333835fc649b5049feabc8d0b5b8dbcc3c151b73bd76eaf1554"}');
CREATE TABLE oc_agent_reply(cut TEXT NOT NULL,op TEXT NOT NULL,reply TEXT NOT NULL,PRIMARY KEY(cut,op));
CREATE TABLE hb_state(ref TEXT PRIMARY KEY, state TEXT NOT NULL);
INSERT INTO hb_state VALUES('42bc82f60dac4202db93d9476d9e573b','{"stream":{"path":"/motor-home/tmp/.tmpaGM6BY/opencode-97a58696-4bc2-4d15-8805-83ac7c2de505.suffix","length":4087,"sha256":"4f07bbf112ee1333835fc649b5049feabc8d0b5b8dbcc3c151b73bd76eaf1554"},"uploaded":4087,"pending_since":960,"native_offset":0,"native_digest":"","native_checkpoint":null,"native_identity":null,"native_file":null,"native_guards":null,"native_stamp":"","prepared":null}');
CREATE TABLE hb_move(cut TEXT NOT NULL, ref TEXT NOT NULL, state TEXT NOT NULL, PRIMARY KEY(cut,ref));
CREATE TABLE hb_head(ref TEXT PRIMARY KEY, harness TEXT NOT NULL, native TEXT NOT NULL, project TEXT NOT NULL);
INSERT INTO hb_head VALUES('42bc82f60dac4202db93d9476d9e573b','opencode','head','/motor-home/tmp/.tmpaGM6BY/project');
CREATE TABLE hb_pause(ref TEXT PRIMARY KEY,code TEXT NOT NULL);
CREATE TABLE hb_scan_state(key TEXT PRIMARY KEY, data TEXT NOT NULL);
INSERT INTO hb_scan_state VALUES('highwater:42bc82f60dac4202db93d9476d9e573b','{"message":4,"session":4,"part":0}');
INSERT INTO hb_scan_state VALUES('initialized:42bc82f60dac4202db93d9476d9e573b','true');
INSERT INTO hb_scan_state VALUES('observation:42bc82f60dac4202db93d9476d9e573b','2');
INSERT INTO hb_scan_state VALUES('tail:42bc82f60dac4202db93d9476d9e573b:session','[{"rowid":4,"key":"worker-child","owner":"worker-child","updated":1,"message":"","created":1,"parent":"worker"},{"rowid":3,"key":"worker","owner":"worker","updated":1,"message":"","created":1,"parent":null},{"rowid":2,"key":"child","owner":"child","updated":1,"message":"","created":1,"parent":"head"},{"rowid":1,"key":"head","owner":"head","updated":1,"message":"","created":1,"parent":null}]');
INSERT INTO hb_scan_state VALUES('tail:42bc82f60dac4202db93d9476d9e573b:message','[{"rowid":4,"key":"msg-worker-child","owner":"worker-child","updated":1,"message":"","created":1,"parent":null},{"rowid":3,"key":"msg-worker","owner":"worker","updated":1,"message":"","created":1,"parent":null},{"rowid":1,"key":"msg-head","owner":"head","updated":2,"message":"","created":1,"parent":null}]');
INSERT INTO hb_scan_state VALUES('tail:42bc82f60dac4202db93d9476d9e573b:part','[]');
INSERT INTO hb_scan_state VALUES('last_poll:42bc82f60dac4202db93d9476d9e573b','960000');
INSERT INTO hb_scan_state VALUES('census_sequence','1');
INSERT INTO hb_scan_state VALUES('rotation_after','"42bc82f60dac4202db93d9476d9e573b"');
INSERT INTO hb_scan_state VALUES('reconcile_needed:42bc82f60dac4202db93d9476d9e573b','false');
CREATE TABLE hb_scan_owner(session TEXT NOT NULL,ref TEXT NOT NULL,PRIMARY KEY(session,ref));
INSERT INTO hb_scan_owner VALUES('child','42bc82f60dac4202db93d9476d9e573b');
INSERT INTO hb_scan_owner VALUES('head','42bc82f60dac4202db93d9476d9e573b');
CREATE TABLE hb_scan_row(ref TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,rowid_value INTEGER NOT NULL,updated INTEGER NOT NULL,owner TEXT NOT NULL,message TEXT NOT NULL,created INTEGER NOT NULL,hot INTEGER NOT NULL DEFAULT 0,read_at INTEGER NOT NULL DEFAULT 0,hot_until INTEGER NOT NULL DEFAULT 0,seen INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(ref,table_name,row_key));
INSERT INTO hb_scan_row VALUES('42bc82f60dac4202db93d9476d9e573b','session','child',2,1,'child','',1,0,0,0,1);
INSERT INTO hb_scan_row VALUES('42bc82f60dac4202db93d9476d9e573b','session','head',1,1,'head','',1,0,0,0,1);
INSERT INTO hb_scan_row VALUES('42bc82f60dac4202db93d9476d9e573b','message','msg-head',1,2,'head','',1,0,0,0,1);
CREATE TABLE hb_scan_dirty(ref TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,PRIMARY KEY(ref,table_name,row_key));
CREATE TABLE hb_scan_delta(token TEXT NOT NULL,table_name TEXT NOT NULL,row_key TEXT NOT NULL,hash TEXT,PRIMARY KEY(token,table_name,row_key));
CREATE TABLE hb_scan_cut(token TEXT PRIMARY KEY);
CREATE TABLE hb_retention(ref TEXT PRIMARY KEY,identity TEXT NOT NULL,last_seen INTEGER NOT NULL,absent_since INTEGER);
INSERT INTO hb_retention VALUES('42bc82f60dac4202db93d9476d9e573b','42bc82f60dac4202db93d9476d9e573b',1920,NULL);
DELETE FROM sqlite_sequence;
CREATE TRIGGER harness_forward_only BEFORE UPDATE OF state ON harness_delivery
WHEN NOT (
    (OLD.state = 'accepted' AND NEW.state IN ('handed_to_host', 'not_sent')) OR
    (OLD.state = 'handed_to_host' AND NEW.state IN ('landed', 'not_sent', 'outcome_unknown')) OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'landed' AND json_extract(NEW.receipt, '$.state.evidence.evidence') = 'host_history') OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'not_sent' AND json_extract(NEW.receipt, '$.state.reason.reason') = 'host_exited_before_landing')
)
BEGIN SELECT RAISE(ABORT, 'harness_invalid_transition'); END;
CREATE TRIGGER harness_agent_delivery_insert BEFORE INSERT ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_delivery_update BEFORE UPDATE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session IN (OLD.session, NEW.session))
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_delivery_delete BEFORE DELETE ON harness_delivery
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_insert BEFORE INSERT ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = NEW.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_update BEFORE UPDATE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE TRIGGER harness_agent_steer_delete BEFORE DELETE ON harness_emulated_steer
WHEN (SELECT active FROM harness_agent_swap) = 0 AND EXISTS (SELECT 1 FROM harness_agent_fence WHERE session = OLD.session)
BEGIN SELECT RAISE(ABORT, 'harness_session_moving'); END;
CREATE INDEX hb_move_incoming ON hb_move(cut,ref) WHERE json_extract(state,'$.incoming')=1;
CREATE INDEX hb_scan_hot ON hb_scan_row(ref,hot,owner) WHERE hot>0;
CREATE INDEX hb_scan_message ON hb_scan_row(ref,table_name,message,hot) WHERE hot>0;
CREATE INDEX hb_scan_recent_user ON hb_scan_row(ref,hot_until) WHERE table_name='message' AND hot=2;
CREATE INDEX hb_scan_owner_ref ON hb_scan_owner(ref,session);
CREATE INDEX oc_agent_unrepaired ON oc_agent_bundle(ref,json_extract(bundle,'$.stream.length') DESC) WHERE json_extract(bundle,'$.aborted')=1 AND COALESCE(json_extract(bundle,'$.repaired'),0)=0;
COMMIT;
