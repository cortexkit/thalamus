CREATE TABLE IF NOT EXISTS harness_runner_budget_release (
    hold_id TEXT PRIMARY KEY NOT NULL,
    scope TEXT,
    expires_at_ms INTEGER NOT NULL,
    due_ms INTEGER NOT NULL DEFAULT 0,
    backoff_ms INTEGER NOT NULL DEFAULT 30000
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_budget_release_due ON harness_runner_budget_release(due_ms, hold_id);
