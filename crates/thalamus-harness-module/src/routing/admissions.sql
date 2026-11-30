CREATE TABLE IF NOT EXISTS harness_runner_routing_admissions (
    seq INTEGER PRIMARY KEY,
    session_ref TEXT NOT NULL,
    run_id TEXT NOT NULL,
    admission_id TEXT NOT NULL,
    module TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    account TEXT NOT NULL,
    head_turn INTEGER NOT NULL,
    origin TEXT,
    limited INTEGER NOT NULL DEFAULT 0,
    UNIQUE (module, admission_id)
);
CREATE INDEX IF NOT EXISTS harness_runner_routing_admissions_session
    ON harness_runner_routing_admissions (session_ref);
