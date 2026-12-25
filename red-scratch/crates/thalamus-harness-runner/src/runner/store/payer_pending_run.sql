CREATE TABLE IF NOT EXISTS harness_runner_payer_pending_run (
    session_ref TEXT NOT NULL,
    response_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (session_ref, response_id),
    FOREIGN KEY (session_ref, response_id)
        REFERENCES harness_runner_payer_awaiting(session_ref, response_id) ON DELETE CASCADE
) WITHOUT ROWID;
