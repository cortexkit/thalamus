# fork-effort-v1

Bodies from Agent Runner's `fork_effort` (llm-runner 0.8.59): a voice question may ask
to run at a lower effort than the head's request it answers from.

| File | What it is |
| --- | --- |
| `role-describe.json` | OpenCode 2's served `role.describe`, naming `fork_effort` |
| `fork-ask-lowered-request.json` | a `session.fork_ask` carrying `effort: "low"` |
| `fork-ask-lowered-answer.json` | its answer: the model allows the lowered effort, so `effort_applied: "low"` |
| `fork-ask-unlowered-request.json` | a later question on the same fork with no `effort` |
| `fork-ask-unlowered-answer.json` | its answer, at the head's effort, with no `effort_applied` |

An answer names `effort_applied` only when the request went out at the lowered effort;
an answer without it ran at the head's effort. Effort is only lowered, never raised.

Recorded on Linux against real OpenCode 2.3.0 with a loopback stand-in model, from the
committed tree:

```sh
THALAMUS_FORK_EFFORT_SAMPLES=$PWD/crates/thalamus-harness-module/test-vectors/fork-effort-v1 \
  THALAMUS_OPENCODE2_BIN=<opencode> cargo nextest run --locked -p thalamus-harness-module \
  --features test-support --lib --run-ignored only -E 'test(/real_opencode2_fork_effort_handoff/)'
```

Content is synthetic: no account, machine, path or personal data.
