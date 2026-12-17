CREATE TABLE IF NOT EXISTS harness_runner_tool_result (
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL CHECK(length(call_key)>0),
    result_format TEXT,
    incarnation TEXT,
    dispatches INTEGER,
    provider_key TEXT,
    lines_omitted INTEGER CHECK(lines_omitted>=0),
    bytes_omitted INTEGER CHECK(bytes_omitted>=0),
    result_mid TEXT,
    result_part TEXT,
    PRIMARY KEY(session_ref,call_key),
    CHECK((result_format IS NULL) = (incarnation IS NULL)
      AND (result_format IS NULL) = (dispatches IS NULL)
      AND (result_format IS NULL) = (provider_key IS NULL)),
    CHECK((lines_omitted IS NULL) = (bytes_omitted IS NULL)),
    CHECK((result_mid IS NULL) = (result_part IS NULL))
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS harness_runner_tool_result_by_part
    ON harness_runner_tool_result(session_ref,result_mid,result_part)
    WHERE result_mid IS NOT NULL;

-- A previous writer can still retire tool-call records. A cut belongs to the
-- journaled result even after pruning; a proof alone serves only a pending reply.
CREATE TRIGGER IF NOT EXISTS harness_runner_tool_result_drop_proof
    AFTER DELETE ON harness_runner_tool_call
    BEGIN
        DELETE FROM harness_runner_tool_result
        WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key AND lines_omitted IS NULL
          AND NOT EXISTS (SELECT 1 FROM harness_runner_yielded_call
                          WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key AND noticed_at IS NULL);
    END;
