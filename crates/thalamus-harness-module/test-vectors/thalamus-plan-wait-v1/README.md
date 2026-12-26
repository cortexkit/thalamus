# Plan waits in a chat

`01` through `05` show one run entering a timed account wait, receiving a later
reset from routing, resuming, meeting the limit again without a time, and
completing. The three `01` reads and `01-timed.run-paused.json` describe the
same pause at the same clock time. `session-subscribe.json` records that run's
stream in order. `06` shows a separate run cancelled while paused, with its own
subscribe stream.

`resume_not_before_ms` appears on status, the head's `last_run_state` and the
paused stream event when the time is known, but never on result. Status and
result carry the error; the head has no `last_run_error` for a pause. The
durable `run_paused` is not a turn ending. The second pause retains the first
error, including its old reset; read `awaits.next_ms` for the current time.

Captured by `plan_pause_recorded_reader_sequence` in `thalamus-harness-runner`
using the runner's test clock. The recorder replaces the random session
incarnations with fixed IDs. To record into a fresh directory, set
`THALAMUS_RECORD_PLAN_WAIT` to its path relative to the repository root and run
that test. Verify the published directory with `sha256sum -c SHA256SUMS`.
