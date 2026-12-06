-- A stored result prunes expired tool-call tombstones for its session. Seek to
-- that age range without walking live calls or recent tombstones. The DELETE
-- still checks dispatch records to keep remote identities needed by reads.
CREATE INDEX IF NOT EXISTS harness_runner_tool_call_prune
    ON harness_runner_tool_call(session_ref, changed_at) WHERE state='tombstone';
