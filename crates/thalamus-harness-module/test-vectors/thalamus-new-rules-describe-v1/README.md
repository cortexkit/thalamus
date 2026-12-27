# `role.describe` with the new rules

What `role.describe` answers for each harness once these four rules are switched on. The answers
come from the runner's own code with a stand-in host.

| In `capabilities` | What it allows |
|---|---|
| `wait_for_account` | a send with `wait_for_account: true`, and `waiting_send` in `session.head` |
| `session_hold` | the call `session.hold`, which is then also in `ops` |
| `on_spend_limit` | a send with `on_spend_limit: "refuse"` |
| `turn_end_stamp` | a reply's closing word with its time, on reads and at the head |

Everything else is as without them. A caller sends one of these members only to a harness whose
description names its group.
