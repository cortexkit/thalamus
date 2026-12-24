-- The turn notes that no skip ended yet, by the id of the call each one follows. A landing
-- names its call `<message>/<call>` on some harnesses and by the call's id alone on others.
-- Tx::OPEN_TURN_NOTES_AT repeats this expression and condition word for word.
CREATE INDEX IF NOT EXISTS harness_runner_open_turn_note
    ON harness_runner_send(session_ref,
        CASE WHEN instr(json_extract(record,'$.ordered.tool_result.call_key'), json_extract(record,'$.ordered.tool_result.mid')||'/')=1
             THEN substr(json_extract(record,'$.ordered.tool_result.call_key'), length(json_extract(record,'$.ordered.tool_result.mid'))+2)
             ELSE json_extract(record,'$.ordered.tool_result.call_key') END)
    WHERE json_extract(record,'$.ordered.landed_as') IN ('turn_system','turn_system_cleared')
      AND json_extract(record,'$.ordered.turn_note_skipped') IS NULL;
