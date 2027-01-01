-- Keep the lifetime even after the runner record and stream cursor are gone. A rollback build
-- can finish a stream discard without touching this queue, so the disappearance of that work
-- does not prove that the chat was deleted here. Only confirmed debts can be sent.
CREATE TABLE harness_runner_fragment_delete (
    container TEXT NOT NULL,
    lifetime TEXT NOT NULL,
    session_ref TEXT NOT NULL,
    owner_container TEXT NOT NULL,
    eligible INTEGER NOT NULL CHECK (eligible IN (0, 1)),
    linked INTEGER NOT NULL DEFAULT 1 CHECK (linked IN (0, 1)),
    agent_id TEXT NOT NULL,
    first_deleted_at_ms INTEGER,
    due_at_ms INTEGER NOT NULL,
    failures INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (container, lifetime)
);
CREATE INDEX harness_runner_fragment_delete_session
    ON harness_runner_fragment_delete(session_ref, linked);
CREATE INDEX harness_runner_fragment_delete_due
    ON harness_runner_fragment_delete(due_at_ms, container, lifetime);
