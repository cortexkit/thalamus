# thalamus-declined-cost-v1

What readers see of a message after the person answered no to its cost (llm-runner 0.10.124,
§9.33). Until 0.1.7 the message went on waiting for room under the limit. The bodies are recorded
from the runner on a stand-in host with a fixed clock, a stand-in router and a stand-in budget
owner. The amounts, the model and the ids are made up. The recorder pretty-prints the JSON.

| Files | The case |
|---|---|
| `before-the-start.*` | The no came before the message reached the program: `not_delivered` with the reason `spend_limit_reached`. The model never saw the words. |
| `first-request.*` | The program had the message, and the no came to its first request. `nothing_ran: true` says that no request left the computer. |
| `later-request.*` | The no came to a later step. What the turn finished stays in the chat, and `nothing_ran` is absent. |

Each case has `run.status`, `run.result`, `session.head`, `session.send_status` and the live
`run_finished` frame. In all of them the limit carries `reason: "declined"`. Nobody sends such a
message again by itself. All four harnesses answer alike.

To compare the live bodies with these files and check the sums, from the repository root:

```sh
cargo test --locked -p thalamus-harness-module --features test-support the_published_samples_are_what_a_declined_cost_answers
(cd crates/thalamus-harness-module/test-vectors/thalamus-declined-cost-v1 && sha256sum -c SHA256SUMS)
```

To record a new set, name a new folder in `THALAMUS_DECLINED_COST_SAMPLES` and run the same test.
Don't write over this set.
