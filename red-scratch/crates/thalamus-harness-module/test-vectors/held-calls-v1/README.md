# A run that waits for a held tool call, version 1

These bodies use `llm-runner` 0.10.69 (`held_calls`, `run_awaits`). A tool provider answered
a call with a held reply: the result comes later, here once a person has consented. They are
the same on OpenCode 2, Pi, Claude Code and Antigravity.

- `waiting-run-status.json`: reply body for `run.status` while the call is held.
- `waiting-head-last-run-state.json`: `last_run_state` of `session.head` at that time.
- `waiting-control-event.json`: the stored `session.subscribe` frame when the list of held
  calls changed. It has no typed `event`; `held_calls` and `awaits` are beside `run_id`.
- `waiting-display-event.json`: the live frame that goes out with it.
- `answered-run-status.json`: `run.status` once the call has its result and the run goes on.
- `answered-control-event.json`: the stored frame for that change. An empty list is left out.

The run stays `active`. The wait has no `deadline_ms`, because the provider decides when it
ends. `reason` in a held call is the provider's own word. A call that a daemon upgrade cut
off has the reason `daemon_upgrade`.

The bodies come from a stand-in run in the test
`held_call_answers_match_the_published_samples`, with the run and session ids replaced. To
record them again, set `THALAMUS_RECORD_HELD_CALLS_DIR` to a new folder and run that test.
Verify the files with `shasum -a 256 -c SHA256SUMS` from this directory.
