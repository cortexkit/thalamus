# thalamus-session-hold-v1

What a chat answers while its owner has put it to sleep with `session.hold` (llm-runner 0.10.83,
§9.34). The bodies are recorded from the runner on a stand-in host with a fixed clock. The model,
the words and the ids are made up, and no login or real host is used. The recorder pretty-prints
the JSON.

| File | What it is |
|---|---|
| `hold-on.reply.json` | `session.hold` with `on: true`. `waiting` counts the messages that wait in the chat. |
| `send.reply.json` | `session.send` during the hold. The message is taken and waits. |
| `send-status.reply.json`, `run-status.reply.json` | `session.send_status` and `run.status` of that message. `awaits` says that a person ends the wait, and the reason is the one that the owner gave. |
| `head.reply.json` | `session.head` of the sleeping chat. |
| `hold-again-with-an-older-rev.reply.json` | A `session.hold` whose `rev` isn't newer changes nothing. The answer is the hold that stands. |
| `hold-off.reply.json` | `session.hold` with `on: false`. The message goes out after it. |
| `send-status-after.reply.json`, `head-after.reply.json` | The same reads after that. |
| `not-the-owner.refusal.json` | Another module can't put the chat to sleep. |
| `unknown-chat.refusal.json` | The runner has no such chat. |

A refusal is the body of an ERROR frame. All four harnesses answer alike.

To compare the live bodies with these files and check the sums, from the repository root:

```sh
cargo test --locked -p thalamus-harness-runner the_published_samples_are_what_a_chat_on_hold_answers
(cd crates/thalamus-harness-module/test-vectors/thalamus-session-hold-v1 && sha256sum -c SHA256SUMS)
```

To record a new set, name a new folder in `THALAMUS_SESSION_HOLD_SAMPLES` and run the same test.
Don't write over this set.
