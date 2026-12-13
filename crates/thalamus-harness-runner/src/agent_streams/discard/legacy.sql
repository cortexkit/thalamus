CREATE TABLE harness_runner_legacy_discard (
    head_ref TEXT NOT NULL,
    container TEXT NOT NULL,
    attempted_at_ms INTEGER NOT NULL,
    due_at_ms INTEGER,
    failures INTEGER NOT NULL,
    discarded INTEGER NOT NULL,
    PRIMARY KEY (head_ref, container)
) WITHOUT ROWID;

CREATE INDEX harness_runner_legacy_discard_attempted ON harness_runner_legacy_discard (attempted_at_ms);
