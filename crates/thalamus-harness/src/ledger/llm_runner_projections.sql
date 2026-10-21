-- run.status, run.result, session.head and the page encoder read this copy of each run
-- record without its tool-call list and call cursors, so they never decode every call a
-- long run made just to learn its state.
ALTER TABLE harness_runner_run ADD COLUMN summary TEXT;
UPDATE harness_runner_run SET summary=json_remove(record, '$.calls', '$.call_cursors');

-- Finds the host messages on either side of a runner-owned entry (a send delivered with
-- a tool result) without walking the lineage.
CREATE INDEX harness_runner_entry_origin ON harness_runner_entry(session_ref, lineage, origin, ordinal);

-- Entry rows written before this version have no run summaries yet. Their lineage
-- catalog keeps projection_through NULL, which makes the module rebuild that lineage's
-- summaries from its entries once when it opens the store. `state` in the summary table
-- is unused: a run's state lives in harness_runner_run.
UPDATE harness_runner_lineage SET projection_through=NULL;
DELETE FROM harness_runner_run_summary;
