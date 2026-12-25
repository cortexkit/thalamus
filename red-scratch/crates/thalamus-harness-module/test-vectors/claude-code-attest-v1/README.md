# Claude Code attest reader samples, v1

Recorded from the committed runner implementation at
`d00ce5f7a9aea776efb71eca25a3c9b1d5fe1c5b`, using real Claude Code **2.1.318** on
Linux and the loopback stand-in model. The installed host, live accounts and personal
conversations were not used. The Claude Code binary's SHA-256 was
`708c77b204db30086ff6f1ed34577bda03e1be74ced80557cbf7b54249ebf0bd`.

These are the runner's actual serialized answers, not constructed reader mocks.
The test sends a person's message with `client_message_id: "person-message-1"`,
then applies a view inserting a summary before the existing messages. A second send
is an automatic notice relaying agent-a's words, named Ada. The model makes a tool
call under that view. The test takes the person's and notice's part numbers from
the actual request the stand-in received, reads them against that call's
`<provider message id>/<tool_use id>` key, and checks the resolved bytes and marks.
It also asks the known call for a number its request never showed.

## Files

| File | Runner surface | What a reader can check |
| --- | --- | --- |
| `tag-read.json` | `session.read {tag, call_key}` | `{entry, part}` answer for the person's words; part index 0, sender and app client id always included |
| `unknown-tag.json` | Refused tag selector | Bare error body: `unknown_tag`, not an empty success |
| `read-with-marks.json` | `session.read` with `include_display_facts: true`, one message | The relayed notice has `notice: true` and `speaks_for` with both agent id and display name, beside its sender; the body remains the sent text |
| `role-describe.json` | `role.describe` | Declares `tag_read`, `message_marks`, their prerequisites, `notice_with_speaks_for` and `notice_keep` |

The `[[script:...]]` text is the loopback model's scripted-plan selector, deliberately
part of the synthetic prompt. The message, run, session and incarnation ids and
timestamps are from the isolated test session. No path, credential, device id,
account id, user name, machine name, email address or personal message is included.
The recorder rejects personal-data patterns before writing these files. No fields
in these answers needed post-recording scrubbing.

## Reproducing a new recording

On a networked Linux builder, from the committed source tree:

```sh
bash probes/claude-code-linux/fetch.sh /tmp/cc
THALAMUS_CC_ATTEST_SAMPLES="$PWD/attest-new-recording" \
THALAMUS_CLAUDE_CODE_BIN=/tmp/cc/claude \
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  -E 'test(real_claude_code_attest_resolves_view_tags_and_keeps_send_marks)' \
  --run-ignored only
```

The named test is
`runner::tests_claude_code_real::attest::real_claude_code_attest_resolves_view_tags_and_keeps_send_marks`.
The repository's nextest profile bounds each test with a slow-timeout. Publish later
recordings in a new versioned folder rather than changing this sample set.

`SHA256SUMS` covers the four JSON files and this README, excluding itself. Verify
with `sha256sum -c SHA256SUMS` (Linux) or `shasum -a 256 -c SHA256SUMS` (macOS).
