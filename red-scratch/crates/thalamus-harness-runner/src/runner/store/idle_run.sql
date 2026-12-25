-- Keep this migration predicate and the reader in lockstep. Missing summaries and
-- unknown states are not evidence that the session is idle.
(COALESCE(json_extract(summary,'$.state') IN ('completed','interrupted','cancelled',
 'error','max_steps','context_ceiling','retracted'),0)=0
 OR COALESCE(json_array_length(summary,'$.held_calls'),0)>0)
