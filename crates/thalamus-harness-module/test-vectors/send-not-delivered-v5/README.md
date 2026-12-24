# Send replies for a send that never reached its host, version 5

These are synthetic `llm-runner/v1` bodies for `not_delivered`. The runner
proved the send's words never ran and can no longer run. The sender may send
the same words with a new `send_id`. The old `send_id` keeps the final reply
with a `reason` and no `delivered` member. Readers keep any `reason` string
they do not recognize. This differs from
`delivered.as: "unknown"`, whose outcome could not be established.

Version 5 changes only file 06: the stored `run_ended` frame now carries the run's `awaits`
beside its `state` too, as the run's status and result do (llm-runner §6.1.1: "Every terminal
`error` run carries `awaits`", the same on the stream as on every other surface).

Version 4 changes only the baseline's rung lists: a session a send creates now lists `on_next_view` (llm-runner 0.10.30) between `on_history_rebuild` and `immediately`, on both surfaces. Every other member is unchanged. Earlier versions remain unchanged beside this set.

A send that starts its own run ends that run too. The run takes no model
step and reads `error` with `class: "handover_failed"`, `provider_code:
"provider_error"` and `cause: "nothing_written"`. Version 3 adds the same
`awaits` to the run's status, result and `run_finished` event: `party:
"nobody"` and `since_ms` set to the recorded end time. The send replies are
unchanged. Versions 1 and 2 remain unchanged beside this set.

## Files and requests

The stand-in refuses both hand-overs before the ledger records them, as a
host that cannot take the prompt would. It uses a fixed clock, an empty store
and a synthetic OpenCode 2 binding with session `s1`, owned by `prefrontal-core`.

| File | Operation | Body |
| --- | --- | --- |
| `01-send-reply-pending.json` | `session.send` | The first reply (before hand-over), with `pending`, a `submission_id` and the run id. |
| `02-send-status-not-delivered-handover-failed.json` | `session.send_status` | After the second refused hand-over, `not_delivered` with `reason: "handover_failed"`. |
| `03-send-resend-same-id-not-delivered.json` | `session.send` | The same request again returns the same answer without another hand-over. |
| `04-run-status-handover-failed.json` | `run.status` | The send's run ended `error`. |
| `05-run-result-handover-failed.json` | `run.result` | The result of that same run. |
| `06-run-ended-event-handover-failed.json` | `session.subscribe` | The `run_finished` frame replayed from the start of the stream. |
| `07-send-status-not-delivered-withdrawn.json` | `session.send_status` | The test sets `reason: "withdrawn"` in the stored mark; the runner does not emit it yet. |

The send request is
`{"prompt":"Synthetic prompt never handed over","send_id":"never-handed","model":{"provider":"anthropic","model":"claude-opus-5"}}`.
The send status uses the same `send_id`; the run operations use only the
`run_id` from file 02. The send replies also carry the session's `baseline`,
as for any first send.

## Checking and recording

`send_not_delivered_bodies_are_pinned` checks each reply byte for byte and
decodes it with the type used by readers. The JSON files have no added newline.
`SHA256SUMS` covers the seven JSON files and this README, but not itself.

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib send_not_delivered_bodies_are_pinned
```

Set `THALAMUS_RECORD_DIR` to an output directory (absolute or relative to the
repository root) to record instead of comparing. Publish a new version instead
of replacing an existing set. No real host, user account, login or live store
is used.
