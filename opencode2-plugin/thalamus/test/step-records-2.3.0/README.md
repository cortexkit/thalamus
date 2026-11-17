# Selected OpenCode 2.3.0 stand-in records

These are additional recordings, not replacements for the 2.2.3 corpus in
`../step-records/`. They were recorded on Linux from commit
`2a39512276b46a224738d92e5462e439a07cafaf` with OpenCode 2.3.0 and loopback stand-in
models. They contain synthetic test prompts only, no person's conversation or login.

The real-host selection was:

```sh
THALAMUS_STEP_RECORDS_DIR=<empty-folder> THALAMUS_OPENCODE2_BIN=<opencode-2.3.0> \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only --no-fail-fast --test-threads 4 \
  -E 'test(real_opencode2_a_tool_change_strips_earlier_signed_reasoning) | test(real_opencode2_a_turn_opencode_failed_ends_its_run_with_the_error) | test(real_opencode2_fork_extends_the_heads_last_request_on_the_anthropic_route)'
```

`THALAMUS_UNASKED_STEPS` was unset, so a model step could not bypass asking the module
for its request surface. The selection ran four tests: three passed; the Anthropic fork
test failed because a new automatic head request followed completion of the child.
Record mode forces full rendering; it does not exercise the live optimization that
appends to a kept request without asking the module again.

Packed with `../step-records/pack.py`. Recorder home paths were replaced by the packer;
the Linux checkout root was additionally replaced by `/repo`, and the builder scratch
root by `/scratch`. JSON keys, request strings, synthetic row/session IDs and signatures
were otherwise retained. Gzip timestamps are zero. A scan found no user home paths,
account checkout paths or email addresses.

| File | Records | Coverage |
| --- | ---: | --- |
| `real-opencode2-failed-turn.1.jsonl.gz` | 3 | Plugin refusal after a tool call, then queued send |
| `real-opencode2-floor.1.jsonl.gz` | 7 | Signed reasoning across tool changes and a module restart |
| `real-opencode2-floor-view.1.jsonl.gz` | 7 | Same signed-reasoning scenario with a view |
| `real-opencode2-fork-anthropic.1.jsonl.gz` | 3 | Head requests, including the new automatic subagent-completion message |
| `real-opencode2-fork-anthropic.2.jsonl.gz` | 1 | Child request; replay excludes child sessions because they depend on the head's kept request |

Replay the new records alongside the old corpus from `opencode2-plugin/thalamus`:

```sh
THALAMUS_STEP_RECORDS=$PWD/test/step-records-2.3.0 \
  node --test --test-reporter=tap test/same-bytes.test.ts test/number.test.ts test/unasked.test.ts
```

This ran 19 tests, all passing. No record in this selection contains both an assistant
error and a reasoning part. OpenCode 2.3.0 can preserve same-model reasoning with its
signature instead of turning failed/interrupted reasoning into plain text, and can cut
a failed reply after its last local tool call. Those changes still need dedicated inputs;
green replay here does not cover them.

`../fork-provider-requests-2.3.0.json` separately holds eight HTTP request shapes from
one Anthropic and one OpenAI fork run. A temporary probe-only recorder persisted the
stand-in's existing in-memory captures, then was removed. Only session-affinity,
parent-session and user-agent headers were retained; authorization, trace, host and
transport headers were dropped. Those captures show a correctly parented child request
followed by an automatic request on the head with a `<subagent ... state="completed">`
message. Neither rendered child request has extra text telling the model that its session
is a fork. No cache-warming request was observed in these short captures; no long-idle
default-warming claim is made.
