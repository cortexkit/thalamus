# Host retry wait replies, version 1

Recorded on Linux from Thalamus commit `19d599105875f27c352807b989d369534da1cd20`.
Each pair is the decoded `run.status` and `session.head` result, without the outer
`result` envelope and with whitespace added for reading. The three tests use scratch
sessions and a loopback model that returns HTTP 529 to the first request and succeeds
on the second. They use no installed session, real account, or live model service.

| File prefix | Pinned host | Wait reason | Attempt |
|---|---|---|---|
| `opencode2` | OpenCode 2.4.3 | `server_busy` | 2 |
| `pi` | Pi 1.7.0 | `provider_retry` | 1 |
| `claude-code` | Claude Code 2.1.332 | `server_busy` | 1 |

The host's attempt number is kept as announced. Pi's error is text only, so the
runner does not infer a 529 from it. The run stays `active`; its wait is at `awaits`
in `run.status` and `last_run_state.awaits` in `session.head`. The times belong to
the recording computer; their difference is the announced wait as seen by the runner.

To record again, stage the pinned binaries and build `ck-thalamus-harness` with
`cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness`.
Set `THALAMUS_TEST_HOLDER_IMAGE` to that binary's absolute path and
`THALAMUS_RECORD_RETRY_WAITS_DIR` to a new scratch directory, then select
`test(/reports_host_retry_wait/)` in the module's ignored lib tests.
Only the six client replies are in `SHA256SUMS`; the recorder also writes the host
retry announcements so their original fields can be inspected.
