# structured-output-v1

`run.status` and `run.result` response bodies from Agent Runner's OpenCode 2
implementation of llm-runner 0.8.60 §9.4. Each JSON file contains the two response
bodies under `run_status` and `run_result`. Their `structured_output` members are
identical. Data, message ids and tool inputs are synthetic; no account, machine,
project path or personal data is included.

Recorded on Linux from implementation commit
`27bc30bd4544261aea62010391a0a9d73d8504d2`, using the module's in-memory OpenCode 2
stand-in host and real admission, tool-lane, durable intake and response readers:

```sh
THALAMUS_STRUCTURED_SAMPLES=$PWD/crates/thalamus-harness-module/test-vectors/structured-output-v1 \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  runner::structured::tests::record_structured_output_samples -- --exact
```

| File | Structured output |
| --- | --- |
| `submit-passed.json` | `submit_tool`, passed, integer `n` |
| `submit-failed.json` | `submit_tool`, failed, parsed value with a wrong type and pointer error |
| `submit-truncated.json` | `submit_tool`, failed, forty wrong-type fields; errors limited to 32 entries of 256 UTF-8 bytes, `errors_truncated: true`; value remains intact |
| `submit-absent.json` | `submit_tool`, model completed without submitting; no value or errors, empty skipped list |
| `submit-skipped.json` | `submit_tool`, passed, later `read` never executed and listed in emission order |
| `final-text-passed.json` | `final_text`, passed, final assistant text parsed as JSON |
| `final-text-failed.json` | `final_text`, failed, parsed final text with a wrong type and pointer error |

Every example reports `best_effort` and `host_unsupported`: OpenCode 2's tool and
model-request interfaces cannot request provider-strict enforcement. There is no
`enforced` example. The `submit_streamed_siblings` variant allows calls dispatched
before the step's first `submit_result` call to keep their results. The skipped
example contains only a later call. The separate real OpenCode 2.3.0 test proves two requests carry an
identical submit-tool definition and the module records its value. Refusing the
next model request after submit belongs to the plugin and is not claimed by these
module-side samples.

OpenCode 2's shipping `role.describe` leaves the `structured_output` and
`submit_streamed_siblings` capabilities undeclared until prefrontal, the module
that launches workers and reads their results, can decode every response in this
set and distinguish passed, failed and absent values. `SHA256SUMS` covers every
file except itself. Publish a new version
instead of modifying this set after consumers pin its checksums.
