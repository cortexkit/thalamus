-- The sends that went out with a tool result and whose receipt names no stored message yet,
-- by the reply that made the call. When a message is stored, the sends that rode on a result
-- it holds are found here. A receipt from before this index always names something, so none
-- of those is in it.
-- Tx::RIDES_WITHOUT_REF and Tx::RIDES_WITHOUT_REF_ON repeat this expression and condition
-- word for word.
CREATE INDEX IF NOT EXISTS harness_runner_ride_without_ref
    ON harness_runner_send(session_ref, json_extract(record,'$.ordered.tool_result.mid'))
    WHERE json_extract(record,'$.ordered.tool_result') IS NOT NULL
      AND json_extract(record,'$.delivered.as')='step'
      AND json_extract(record,'$.delivered.ref') IS NULL;
