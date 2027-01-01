-- 1 when no request ever went to a provider under the hold, so that its owner stops counting it at
-- once. NULL when that isn't known.
ALTER TABLE harness_runner_budget_release ADD COLUMN nothing_sent INTEGER;
