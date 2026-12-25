# Plan-note undo, v2

One run of `real_opencode2_plan_note_undo_preserves_the_request_prefix` with
OpenCode 2.4.1 on Linux, a temporary Thalamus session, and a loopback stand-in
Anthropic Messages endpoint. Every file comes from that one run, so the message
ids in the read page match the anchors in the step replies. The plan, prompts,
note text, and tool provider are fixtures, including the `/Users/worker/projects/`
example paths in the plan. No live session or credentials were used. v1 stays
beside this set unchanged; v2 adds the `session.baseline` and `session.read`
replies.

| Case | Refresh | First step after the refresh |
| --- | --- | --- |
| `plain` | 310 removes the Display tags instruction and `bash`. | The applied system text and tools stay in place. One note follows the new prompt. |
| `superseded` | 311 restores the original system text and tool set. | The 310 note stays at its original anchor, unchanged. The 311 correction follows the new prompt. The full apply is still pending. |

Files, each the method's params and its reply body as the runner sends it
(`{"result": ...}`):

- `{plain,superseded}.refresh.{params,reply}.json`: `session.refresh` for 310 and 311.
- `{plain,superseded}.step.reply.json`: the plugin recorder's `surface` for the run's
  first request after that refresh, as compact JSON. `plan_notes` are in rendering
  order; `after` is the OpenCode message id each note follows. The step reply's
  `generation` is the applied generation, not the refresh's.
- `superseded.baseline.{params,reply}.json`: `session.baseline` after the 311 run:
  `accepted_generation` 311, `applied_generation` 0, 311 pending.
- `superseded.read.{params,reply}.json`: `session.read` from ordinal 0 after the 311
  run. It holds the prompts and replies and no note: a plan note is a runner record
  placed in each request, never a stored message. Both note anchors appear in it as
  message ids.
- `reconciled.baseline.{params,reply}.json`: `session.baseline` after a
  `session.flush_prefix` and one more run: `applied_generation` 311, nothing pending.

To record a new set, run the named ignored test with `THALAMUS_OPENCODE2_BIN` set
to the pinned OpenCode binary and `THALAMUS_STEP_RECORDS_DIR` set to a fresh absolute
folder. The test writes the params and replies under `plan-note-undo/` there; the
plugin writes each request's record under `plan-note-undo/<session>/`. Take the
`surface` of the earliest record whose `input` holds `First request after generation
310.` or `First request after generation 311.`. Verify this set with
`sha256sum -c SHA256SUMS`; publish a new recording beside it, not over it.
