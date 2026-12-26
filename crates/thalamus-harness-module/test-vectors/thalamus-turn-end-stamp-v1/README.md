# The closing word of each reply

These are runner replies from the stand-in host with `turn_end_stamp` serving
enabled. Discovery is unchanged; the switch is for testing the reader rollout.

- `word.json`: the plan and reply carry `"sent"`.
- `null.json`: the plan has no word, explicitly `null` on the reply.
- `absent.json`: the run has no plan, so the reply has no stamp and the head no
  `plan_reply`.
- `mid-run.json`: the first reply's word survives a plan apply and restart.
  The applied plan clears the word for later steps; the live change names `null`.

Use the reply's own stamp for stored text. The head's `plan_reply` describes
only the plan currently in force. It is not a fallback for unstamped replies.
Without `include_turn_end_word: true`, `session.read` leaves the field out.

To capture these bodies into a fresh directory, set
`THALAMUS_TURN_END_STAMP_SAMPLES` to its absolute path and run
`cargo test --locked -p thalamus-harness-runner --features test-support --lib turn_end_stamp`.
IDs and cursors can vary from one capture to another. Verify the published
files with `sha256sum -c SHA256SUMS` from this directory.
