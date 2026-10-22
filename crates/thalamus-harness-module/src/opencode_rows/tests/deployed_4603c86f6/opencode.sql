PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE session (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES project(id) ON DELETE CASCADE,
 workspace_id TEXT, parent_id TEXT, slug TEXT NOT NULL, directory TEXT NOT NULL,
 path TEXT, title TEXT NOT NULL, version TEXT NOT NULL, share_url TEXT,
 summary_additions INTEGER, summary_deletions INTEGER, summary_files INTEGER,
 summary_diffs TEXT, metadata TEXT, cost REAL NOT NULL DEFAULT 0,
 tokens_input INTEGER NOT NULL DEFAULT 0, tokens_output INTEGER NOT NULL DEFAULT 0,
 tokens_reasoning INTEGER NOT NULL DEFAULT 0, tokens_cache_read INTEGER NOT NULL DEFAULT 0,
 tokens_cache_write INTEGER NOT NULL DEFAULT 0, revert TEXT, permission TEXT,
 agent TEXT, model TEXT, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL,
 time_compacting INTEGER, time_archived INTEGER
);
INSERT INTO session VALUES('head','proj',NULL,NULL,'slug','/motor-home/tmp/.tmpaGM6BY/project',NULL,'title','1.18.35',NULL,NULL,NULL,NULL,NULL,NULL,0.0,0,0,0,0,0,NULL,NULL,NULL,NULL,1,1,NULL,NULL);
INSERT INTO session VALUES('child','proj',NULL,'head','slug','/motor-home/tmp/.tmpaGM6BY/project',NULL,'title','1.18.35',NULL,NULL,NULL,NULL,NULL,NULL,0.0,0,0,0,0,0,NULL,NULL,NULL,NULL,1,1,NULL,NULL);
INSERT INTO session VALUES('worker','proj',NULL,NULL,'slug','/motor-home/tmp/.tmpaGM6BY/project',NULL,'title','1.18.35',NULL,NULL,NULL,NULL,NULL,NULL,0.0,0,0,0,0,0,NULL,NULL,NULL,NULL,1,1,NULL,NULL);
INSERT INTO session VALUES('worker-child','proj',NULL,'worker','slug','/motor-home/tmp/.tmpaGM6BY/project',NULL,'title','1.18.35',NULL,NULL,NULL,NULL,NULL,NULL,0.0,0,0,0,0,0,NULL,NULL,NULL,NULL,1,1,NULL,NULL);
CREATE TABLE message (
 id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES session(id) ON DELETE CASCADE,
 time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL
);
INSERT INTO message VALUES('msg-head','head',1,2,'{"role":"assistant","time":{"completed":2},"text":"edited before the move"}');
INSERT INTO message VALUES('msg-worker','worker',1,1,'{"role":"assistant","time":{"completed":1}}');
INSERT INTO message VALUES('msg-worker-child','worker-child',1,1,'{"role":"assistant","time":{"completed":1}}');
CREATE TABLE part (
 id TEXT PRIMARY KEY, message_id TEXT NOT NULL REFERENCES message(id) ON DELETE CASCADE,
 session_id TEXT NOT NULL, time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL,
 data TEXT NOT NULL
);
CREATE TABLE todo (
 session_id TEXT NOT NULL REFERENCES session(id) ON DELETE CASCADE, content TEXT NOT NULL,
 status TEXT NOT NULL, priority TEXT NOT NULL, position INTEGER NOT NULL,
 time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL,
 PRIMARY KEY(session_id,position)
);
CREATE INDEX session_project_idx ON session(project_id);
CREATE INDEX session_workspace_idx ON session(workspace_id);
CREATE INDEX session_parent_idx ON session(parent_id);
CREATE INDEX message_session_time_created_id_idx ON message(session_id,time_created,id);
CREATE INDEX part_message_id_id_idx ON part(message_id,id);
CREATE INDEX part_session_idx ON part(session_id);
CREATE INDEX todo_session_idx ON todo(session_id);
COMMIT;
