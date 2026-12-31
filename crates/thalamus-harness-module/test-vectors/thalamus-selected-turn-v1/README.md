# A message goes again on the model that the person chose

What an app sends and what the runner answers for `session.send` with
`delivery: "selected_turn"` (llm-runner contract, section 9.39). Third-Party Harnesses declares
the group from 0.1.6 on. Each file holds one `request` and its `reply` or `error`. Every sent
message and every model is made up, and run ids are numbered in the order in which they appear.

The first ten steps are one chat, in the order of their numbers:

| Files | What happens |
|---|---|
| `01-describe` | The runner lists `selected_turn` under `capabilities`. |
| `02-held.*` | The message `old` ended before any model took it, and the person has chosen another model since. |
| `03-retry` | The app sends it again as `next`, which `replaces` `old`. Another turn runs, so it waits. |
| `04-retry-from-another-device` | The same request once more: the same answer, and still one message. |
| `05-send-now` | `session.promote` doesn't bring it into the running turn. |
| `06-waiting.*`, `07-running.*`, `08-answered.*` | It waits, runs in a turn of its own, and has its answer. |
| `09-retry-after-the-answer` | A late repeat gets the state that the message has by then. |
| `10-refused-*` | Requests that are refused. Nothing is stored for them. |

`11-choice-changed.*` is another chat: the person chose yet another model while the message
waited. It ends `not_delivered` with the reason `selection_changed`, and no model gets it.

`*.send-status` is `session.send_status`, `*.head` is `session.head`, and `*.history` is
`session.history` with `form: "display"`.
