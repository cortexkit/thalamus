-- Release to the owner that issued the hold, even after another module takes over budget/v1.
-- NULL keeps the meaning of rows written before holds carried their owner's id.
ALTER TABLE harness_runner_budget_release ADD COLUMN owner TEXT;
