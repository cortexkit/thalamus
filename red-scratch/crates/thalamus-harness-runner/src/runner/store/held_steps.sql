CREATE TABLE IF NOT EXISTS harness_runner_held_step (
    session_ref TEXT NOT NULL,
    mid TEXT NOT NULL,
    step_ref TEXT,
    run_id TEXT NOT NULL,
    step_number INTEGER NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    usage TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    PRIMARY KEY (session_ref, mid)
) WITHOUT ROWID;
CREATE UNIQUE INDEX IF NOT EXISTS harness_runner_held_step_number ON harness_runner_held_step(session_ref, run_id, step_number);
CREATE INDEX IF NOT EXISTS harness_runner_held_step_ref ON harness_runner_held_step(session_ref, step_ref) WHERE step_ref IS NOT NULL;
