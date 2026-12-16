-- Intake records each call against its message and run. Find a retried call's
-- run without walking the session's call history.
CREATE INDEX IF NOT EXISTS harness_runner_call_message
    ON harness_runner_call(session_ref, native_mid);

-- Keep the guard small even when a session has many ordinary runs. Terminal
-- runs still count because a retry can arrive after a later run has started.
CREATE INDEX IF NOT EXISTS harness_runner_submit_run
    ON harness_runner_run(session_ref)
    WHERE json_extract(summary,'$.structured_request.mode')='submit_tool';
