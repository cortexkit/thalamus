# thalamus-outline-v1.1

What `session.outline` says about a chat, and the messages that a reader then asks for by number
(`session.read` with `ordinals`).

The bodies are recorded from the runner on a stand-in host with a fixed clock, once for each of
OpenCode 2, Pi and Claude Code. The words and the ids are made up. The chat has eight turns. Its
older part is sealed, so its messages come from CortexKit's own copy; the newest turns come from
the program. Each file holds the `request` and the `reply`.

| File | What it is |
|---|---|
| `*.outline-whole.json` | `session.outline` of the whole chat, every message listed. |
| `*.outline-prompts.json` | `session.outline` with `select` for the person's messages and `stretches`, so what lies between them is counted. |
| `*.read-prompts.json` | `session.read` of exactly the messages that the outline before it lists. |
| `*.read-whole.json` | `session.read` of the whole chat, to check an outline against the messages themselves. |

OpenCode 2 keeps a tool's result in the reply that called it. Pi and Claude Code keep it in a
message of its own, so the same turn has more messages there.

Version 1.1: Claude Code keeps its results in messages with the role `user`. The outline lists one
that holds nothing else with the role `tool`, as the other programs do. Its row keeps `user`.

To compare the live bodies with these files and check the sums, from the repository root:

```sh
cargo test --locked -p thalamus-harness-runner the_published_samples_are_what_an_outline_answers
(cd crates/thalamus-harness-module/test-vectors/thalamus-outline-v1.1 && sha256sum -c SHA256SUMS)
```
