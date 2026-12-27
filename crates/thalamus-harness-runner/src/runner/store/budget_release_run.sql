-- The run whose last hold a release gives back, once that run is over for good. The budget owner
-- ends the approvals of that run with it. NULL while the run goes on.
ALTER TABLE harness_runner_budget_release ADD COLUMN ended_run_id TEXT;
