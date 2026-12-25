# Persistent reasoning, version 1

`session.send` with `reasoning_mode: "persistent"` (`llm-runner` 0.10.69, group
`persistent_reasoning`). Only OpenCode 2 from version 2.6.0 on declares the group, for models
used with an OpenAI API key that the model catalog says take the mode.

- `refusals.json`: sends that such a runner refuses, each with its refusal. Nothing is stored
  for them. A harness without the group refuses every mode like `unknown-mode`.
- `deadline-run-error.json`: the `error` member of `run.status` after OpenAI cut the run's reply
  at the deadline. The run's `state` is `error`, and the partial reply stays in the chat.

An accepted send gets the same reply as one that names no `reasoning_mode`.

The tests in `crates/thalamus-harness-runner/src/runner/tests_persistent.rs` compare the files
with what the runner answers. Verify them with `shasum -a 256 -c SHA256SUMS` from this directory.
