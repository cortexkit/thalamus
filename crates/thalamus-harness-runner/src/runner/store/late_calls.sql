-- A provider publishes the result of every call it ran, also of those it answered directly. Each
-- one is looked up by the provider's key, which names no chat.
CREATE INDEX IF NOT EXISTS harness_runner_tool_call_by_provider_key
    ON harness_runner_tool_call(provider, provider_key);
CREATE INDEX IF NOT EXISTS harness_runner_yielded_call_by_provider_key
    ON harness_runner_yielded_call(provider, provider_key);
CREATE INDEX IF NOT EXISTS harness_runner_command_by_call_key
    ON harness_runner_user_command(call_key);
