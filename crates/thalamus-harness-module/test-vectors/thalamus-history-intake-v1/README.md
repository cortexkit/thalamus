# While a chat's old messages are read in

A chat that was imported, or came from another computer, is read into the runner once. A long
one takes minutes. These are the runner's answers in that time, recorded with a stand-in program.

| File | When |
|---|---|
| `1-head-while-reading.json` | `session.head` during the reading. `history_intake` is there; `last_ordinal` counts only what is stored so far. |
| `2-frames.json` | What a `session.subscribe` that began meanwhile gets at the end: the event of the last old message, then `history_intake_ended`, once. |
| `3-head-after.json` | `session.head` afterwards, without the member. A message that waited has begun its turn. |

A message sent during the reading is accepted at once and its turn starts after it. A runner
before 0.1.2 sends no end event, so a reader still asks for the head from time to time.

To record the bodies again, set `THALAMUS_HISTORY_INTAKE_SAMPLES` to a folder relative to the
repository root and run
`cargo test --locked -p thalamus-harness-module --features test-support --lib reads_and_sends_answer_while_the_history`.
Identifiers, times and cursors differ from one recording to the next.
