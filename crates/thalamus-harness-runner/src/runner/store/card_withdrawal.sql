-- Spending approvals that an ended run left open. A row stays until the module that asked the
-- person has answered that the card is gone, or that it had none.
CREATE TABLE IF NOT EXISTS harness_runner_card_withdrawal (
    owner TEXT NOT NULL,
    request_id TEXT NOT NULL,
    scope TEXT,
    -- Counts how often this was written, so that an answer settles only what it was sent for.
    owed INTEGER NOT NULL DEFAULT 1,
    due_ms INTEGER NOT NULL DEFAULT 0,
    backoff_ms INTEGER NOT NULL DEFAULT 1000,
    give_up_ms INTEGER,
    PRIMARY KEY (owner, request_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS harness_runner_card_withdrawal_due
    ON harness_runner_card_withdrawal(due_ms, owner, request_id);
