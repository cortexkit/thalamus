# Plan-note undo, v1

Captured from `real_opencode2_plan_note_undo_preserves_the_request_prefix` with
OpenCode 2.4.1 on Linux, a temporary Thalamus session, and a loopback stand-in
Anthropic Messages endpoint. The plan, prompts, note text, and tool provider
are fixtures, including the `/Users/worker/projects/` example paths in the
plan. No live session or credentials were used.

| Case | Refresh | First step after the refresh |
| --- | --- | --- |
| `plain` | 310 removes the Display tags instruction and `bash`. | The applied system text and tools stay in place. One note follows the new prompt. |
| `superseded` | 311 restores the original system text and tool set. | The 310 note stays at its original anchor, unchanged. The 311 correction follows the new prompt. The full apply is still pending. |

`*.refresh.params.json` and `*.refresh.reply.json` contain the request params
and response body for `session.refresh`, without the RPC envelope.
`*.step.reply.json` is the plugin recorder's `surface` object for the first
step after that refresh, written as compact JSON. Its `plan_notes` are in
rendering order, and `after` holds the OpenCode message ID that anchors each
note. Generated IDs vary between recordings. The `generation` in the step
reply is the applied generation, not the accepted refresh generation.

To record a new set, run the named ignored test with `THALAMUS_OPENCODE2_BIN`
set to the pinned 2.4.1 binary, `THALAMUS_TEST_HOLDER_IMAGE` set to the module
built with `test-support`, and `THALAMUS_STEP_RECORDS_DIR` set to a fresh
absolute directory. The test writes its refresh bodies under `plan-note-undo/`
there. From the records in that directory, use the `surface` of the request
whose input has `First request after generation 310.` or `First request after
generation 311.`, respectively. Verify this published snapshot with
`sha256sum -c SHA256SUMS`; publish any new recording beside it, not over it.
