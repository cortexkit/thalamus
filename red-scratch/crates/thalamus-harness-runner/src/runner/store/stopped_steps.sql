CREATE TABLE IF NOT EXISTS harness_runner_stopped_step (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    run_id TEXT NOT NULL,
    request_id TEXT,
    response_id TEXT,
    step_ref TEXT,
    facts TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_stopped_step_ref ON harness_runner_stopped_step(session_ref, step_ref) WHERE step_ref IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_stopped_step_request ON harness_runner_stopped_step(session_ref, request_id) WHERE request_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_stopped_step_response ON harness_runner_stopped_step(session_ref, response_id) WHERE response_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS harness_runner_stopped_step_run ON harness_runner_stopped_step(session_ref, run_id);
