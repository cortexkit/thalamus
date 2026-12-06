CREATE TABLE IF NOT EXISTS harness_runner_retirement_erase (
    session_ref TEXT PRIMARY KEY NOT NULL,
    next_table TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;

-- Older builds ignore the worklist but must not reuse a session reference whose
-- old rows are still present. They activate the same fence as the current build.
CREATE TRIGGER IF NOT EXISTS runner_retirement_erase_before_activation
BEFORE UPDATE OF retired ON runner_retention
WHEN NEW.retired=0 AND EXISTS (
    SELECT 1 FROM harness_runner_retirement_erase WHERE session_ref=NEW.session
)
BEGIN
    SELECT RAISE(ABORT, 'retired session erasure pending');
END;
