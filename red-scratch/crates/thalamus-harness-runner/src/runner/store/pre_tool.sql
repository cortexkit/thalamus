-- What the plan's checks before a tool call changed or refused. A call without a row went
-- to its provider as the model wrote it.
CREATE TABLE IF NOT EXISTS harness_runner_pre_tool (
    session_ref TEXT NOT NULL,
    call_key TEXT NOT NULL CHECK(length(call_key)>0),
    record TEXT NOT NULL,
    PRIMARY KEY(session_ref,call_key)
) WITHOUT ROWID;
