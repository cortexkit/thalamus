# run-media-limit-v2

Reader samples for a request refused before it reached the model. The runners
end each run in `error` with `provider_code: media_limit_exceeded` and name the
broken limit in `error.detail.limit`. Version 2 adds the same `awaits` to the
status, result and `run_finished` event: `party: "nobody"` and `since_ms` set
to the recorded end time. Version 1 remains unchanged.

| Files | Host and refusal |
| --- | --- |
| `opencode2-run-{status,result,finished}.json` | OpenCode 2, count limit |
| `pi-run-{status,result,finished}.json` | Pi, request-byte limit |
| `claude-code-run-{status,result,finished}.json` | Claude Code, maximum image edge length once the image count passes a threshold |

The first two files for each host are `run.status` and `run.result`. The third
is the `event` member of a `session.subscribe` control frame. Bodies are
pretty-printed JSON. Fresh run IDs are replaced with a stable ID per host so
readers can match the event and result. Tests use a fixed clock for the end
time. The test scratch directories and
checkout path are scrubbed as `/scratch` and `/repo`. The tests use synthetic
requests and an isolated store. `SHA256SUMS` pins every file except itself.

To re-record, set `THALAMUS_RECORD_RUN_MEDIA_LIMIT_DIR` to an output directory
and run `cargo test --locked -p thalamus-harness-module --features test-support
--lib media_step_refusal_ends_with_the_named_limit` on Linux. The tests write
the fresh bodies there and check their bytes against these files. With the
variable unset they still compare but write nothing.
