CREATE TABLE IF NOT EXISTS harness_runner_late_dispatch_epoch (
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL,
    provider TEXT NOT NULL,
    provider_key TEXT NOT NULL,
    incarnation TEXT NOT NULL,
    dispatches INTEGER NOT NULL,
    scope_epoch TEXT NOT NULL,
    PRIMARY KEY (session_ref, call_key)
) WITHOUT ROWID;

CREATE TRIGGER IF NOT EXISTS harness_runner_drop_late_dispatch_epoch
    AFTER DELETE ON harness_runner_tool_call
    BEGIN
        DELETE FROM harness_runner_late_dispatch_epoch
        WHERE session_ref=old.session_ref AND call_key=old.call_key;
    END;
