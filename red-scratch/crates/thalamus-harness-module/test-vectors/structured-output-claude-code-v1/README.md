# structured-output-claude-code-v1

`run.status` and `run.result` response bodies from Agent Runner driving Claude Code
2.1.329 on Linux with a loopback Anthropic Messages stand-in. Each file contains the
two bodies under `run_status` and `run_result`. The prompts, tools, and results are
synthetic and no live account or provider is used.

| File | Outcome |
| --- | --- |
| `submit-passed.json` | Counted submit with an integer `n` |
| `submit-failed.json` | Counted submit with a wrong type and a pointer error |
| `submit-absent.json` | Completed without a submit; no value or errors |
| `submit-skipped.json` | Earlier tool ran; later tool and duplicate submit were skipped in emission order |
| `final-text-passed.json` | Final assistant text parsed and matched its schema |
| `final-text-failed.json` | Parsed final assistant text did not match its schema |
| `host-interrupted.json` | An ordinary turn stopped by the module while the same process stayed alive |

Structured responses report `best_effort` with `host_unsupported`; this host does not
ask Anthropic for strict validation. The capability is declared only in test builds
until prefrontal's worker readers can distinguish passed, failed, and absent output
in these response bodies. The separate ordinary interruption example
contains no `structured_output` member and shows the reason `host_interrupted`,
not `host_exited`.

To regenerate in a scratch directory on a network-enabled Linux builder:

```sh
bash probes/claude-code-linux/fetch.sh "${TMPDIR:-/tmp}/cc"
THALAMUS_CLAUDE_CODE_BIN="${TMPDIR:-/tmp}/cc/claude" \
THALAMUS_CC_STRUCTURED_OUTPUT_VECTORS="${TMPDIR:-/tmp}/cc-structured-vectors" \
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/tests_claude_code_real::structured_output/)'
```

`SHA256SUMS` covers the samples and this README. Publish a new version if the pinned
files need to change after consumers start using this set.
