-- The calls whose result the plan's checks see before the model does, by the key the call's
-- provider was sent, and what those checks did. Such a call's result is kept nowhere before
-- they have answered, so the reader of a provider's late results looks here first.
CREATE TABLE IF NOT EXISTS harness_runner_post_tool (
    provider TEXT NOT NULL,
    provider_key TEXT NOT NULL CHECK(length(provider_key)>0),
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL CHECK(length(call_key)>0),
    record TEXT NOT NULL,
    PRIMARY KEY(provider,provider_key)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS harness_runner_post_tool_by_call
    ON harness_runner_post_tool(session_ref,call_key);

-- An older build can retire a call's record too. A call that was handed back is still owed
-- its result as a notice, and that result passes the same checks.
CREATE TRIGGER IF NOT EXISTS harness_runner_post_tool_drop
    AFTER DELETE ON harness_runner_tool_call
    BEGIN
        DELETE FROM harness_runner_post_tool
        WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key
          AND NOT EXISTS (SELECT 1 FROM harness_runner_yielded_call
                          WHERE session_ref=OLD.session_ref AND call_key=OLD.call_key AND noticed_at IS NULL);
    END;
