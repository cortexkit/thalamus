-- A restart checks outstanding calls and recent outcomes not yet recorded
-- by the host. Once the host records the result, only the tombstone remains.
CREATE INDEX IF NOT EXISTS harness_runner_tool_call_recovery
    ON harness_runner_tool_call(session_ref, state, changed_at)
    WHERE state != 'tombstone';

-- A stop can mark a handed prompt unknown before the replacement host
-- checks it. Both states must still be discoverable, including on rollback.
CREATE INDEX IF NOT EXISTS harness_delivery_in_flight
    ON harness_delivery(id) WHERE state IN ('handed_to_host','outcome_unknown');

-- Stored routing reports have a run ID but no session key. Keep duplicate
-- IDs visible so the reader can reject ambiguous ownership.
CREATE INDEX IF NOT EXISTS harness_runner_run_by_id ON harness_runner_run(run_id);
