CREATE TABLE personal_task_key (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    key BLOB NOT NULL CHECK (length(key) = 32)
);
INSERT INTO personal_task_key VALUES (1, randomblob(32));

CREATE TABLE personal_task_chat (
    session TEXT PRIMARY KEY NOT NULL,
    profile TEXT NOT NULL,
    folder TEXT NOT NULL,
    project TEXT
);

CREATE TABLE personal_task_deleted_chat (
    session TEXT PRIMARY KEY NOT NULL,
    erased_at_ms INTEGER NOT NULL
);

CREATE TABLE personal_task (
    receipt INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    conversation TEXT NOT NULL,
    chat TEXT NOT NULL,
    profile TEXT NOT NULL,
    harness TEXT NOT NULL,
    process TEXT,
    digest BLOB NOT NULL,
    accepted_at_ms INTEGER NOT NULL,
    handed_at_ms INTEGER,
    answer_by_ms INTEGER,
    finished_at_ms INTEGER,
    recover_by_ms INTEGER,
    result TEXT,
    deleted INTEGER NOT NULL DEFAULT 0,
    stop_needed INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX personal_task_chat_rows ON personal_task(chat);
CREATE INDEX personal_task_conversation ON personal_task(conversation);
CREATE UNIQUE INDEX personal_task_pending ON personal_task(conversation) WHERE finished_at_ms IS NULL;

-- Erasure discards the answers but leaves enough to tell callers why their tasks stopped.
CREATE TRIGGER personal_task_erase_chat AFTER DELETE ON personal_app_chat BEGIN
    INSERT INTO personal_task_deleted_chat VALUES (OLD.session, CAST(unixepoch('subsec') * 1000 AS INTEGER))
        ON CONFLICT(session) DO UPDATE SET erased_at_ms = excluded.erased_at_ms;
    UPDATE personal_task SET
        stop_needed = handed_at_ms IS NOT NULL AND receipt = (
            SELECT max(prior.receipt) FROM personal_task AS prior
            WHERE prior.chat=OLD.session AND prior.conversation=personal_task.conversation
              AND prior.harness=personal_task.harness AND prior.profile=personal_task.profile
              AND prior.process=personal_task.process AND prior.handed_at_ms IS NOT NULL
        ),
        recover_by_ms = NULL,
        finished_at_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER),
        result = NULL,
        deleted = 1
    WHERE chat = OLD.session AND deleted = 0;
    DELETE FROM personal_task_chat WHERE session = OLD.session;
END;
