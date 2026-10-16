CREATE TABLE harness_ui_cursor(binding TEXT PRIMARY KEY, sequence INTEGER NOT NULL, gap INTEGER NOT NULL DEFAULT 0);
CREATE TABLE harness_ui_event(
 binding TEXT NOT NULL, event_id TEXT NOT NULL, sequence INTEGER NOT NULL,
 job_id TEXT, kind TEXT NOT NULL, body TEXT NOT NULL,
 PRIMARY KEY(binding, event_id), UNIQUE(binding, sequence)
);
CREATE TABLE harness_ui_command(
 binding TEXT NOT NULL, command_id TEXT NOT NULL, fingerprint TEXT NOT NULL, response TEXT,
 PRIMARY KEY(binding, command_id)
);
