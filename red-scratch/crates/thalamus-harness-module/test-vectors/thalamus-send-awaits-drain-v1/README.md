# Send awaits a host update drain (v1)

`host_drain_send_awaits_are_published_and_recorded` records these bytes from a
runner with a stand-in OpenCode 2 host and a deterministic clock. The runner
accepts a keyed send from `prefrontal-core` while the host drains for an update,
then hands it to the host after the drain. Under llm-runner 0.10.32 §9, this
wait belongs only on pending sends. Adding or removing it wakes the sender.

1. `session-send.json`: the `session.send` reply when the runner accepts the send.
2. `send-state-added.json`: the `pending` notice that tells the sender to read its status.
3. `session-send-status.json`: the same pending wait read via `session.send_status`.
4. `send-state-cleared.json`: the `active` notice that tells the sender to read status
   again. The new status no longer carries `send_awaits`. Notices are wakeups;
   neither notice carries the wait itself.

`session.head` reports the latest run that has started, not the held send, so
there is no head sample. A `runner_restart` wait has no `next_ms`: the caller
does not know when the replacement will be ready, only when to consider it stuck.

Notices are raw JSON bodies for
`ck.{account}.event.thalamus-harness.send_state.v1.prefrontal-core`.
The RPC samples are JSON reply bodies. None has a trailing newline. To record
into a new directory, set `THALAMUS_SEND_AWAITS_RECORD_DIR` and run the test of
the same name with `cargo test -p thalamus-harness-runner --lib`.
