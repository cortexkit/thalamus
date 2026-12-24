# Output references on Pi, Claude Code and Antigravity, v1

What an app gets for a reply in which the model names the output of a tool, such as `$$tc(5)`
(runner contract section 9.13, group `output_refs`). OpenCode 2 has served it before. The answers
have the same form on all four harnesses.

One folder for each harness: `pi`, `claude-code` and `antigravity`. In each chat the person asks for
a tool call, and in the next turn the model names several numbers in its reply. The real agent ran,
with a stand-in for the model and for the tool. Each `<name>.request.json` has its answer in
`<name>.reply.json`.

- `role-describe`: `output_refs` is declared, with `session.output_refs` and
  `session.output_ref_read` among the operations.
- `session-history-display`: each reply's row has `output_refs`. The reply that names numbers has
  the id of its set and how many it names. A reply that names none has a set with `count: 0`.
- `session-output-refs`: the set, one record for each number, in the order of the text. The number
  of the tool's result is `resolved`, with the call's key, the tool and its provider. A number that
  stands before a message is `unresolved`, `not_a_tool_output`. One that the model never saw is
  `unresolved`, `unknown_tag`. In the chat of Claude Code the reply names 13 numbers, because the
  stand-in's words are fixed before the chat starts.
- `session-output-ref-read`: the output, as the tool gave it, in base64. The numbers and notes that
  the model saw beside it are not in it.

## What a reader must know

- **`held` is not `resolved`.** When a provider handed a call back while it still worked, the record
  says `held`. Its content is what the model saw then, and the late result never replaces it. None
  of these chats has such a call.
- **A row can come without `output_refs` for a moment.** The set is made right after the reply is
  stored. Until then the row says nothing about it, so ask again for such a row.
- **A number keeps its meaning.** It names what the model saw under it when it wrote the reply, also
  after the chat was compacted or messages were undone.
- **Older messages of a moved chat have no sets.** They belong to the session in which the reply was
  written. A row whose text names a number but that has no `output_refs` can't be resolved any more.

`SHA256SUMS` covers every other file here.

## Re-record on Linux

Fetch the three agents as `.cortexkit/WORKER.md` says, and name them in `PI_BIN`,
`THALAMUS_CLAUDE_CODE_BIN` and `THALAMUS_ANTIGRAVITY_BIN`. From the repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_OUTPUT_REFS="$(mktemp -d)" \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only -E 'test(/_shows_the_output_that_a_reply_names$/)'
```
