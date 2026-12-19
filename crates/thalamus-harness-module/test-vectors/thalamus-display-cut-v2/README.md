# thalamus-display-cut-v2

What a reader is served of a tool result the runner cut (llm-runner CONTRACT §11.3.1), as
display history pages, recorded on real hosts with the runner's cut off and forced on. It
replaces `thalamus-display-cut-v1`, which stays as it was. Its sibling set,
`thalamus-read-cut-v2`, holds the `session.read` pages of the same cases.

The runner's cut is still switched off in shipped builds. These pages were recorded with
the cut forced on per runner by a test seam (`Runner::enable_tool_result_cut_for_test`),
built against cortexkit-role-llm-runner 0.10.43.

## Files

`<on|off>-<host>-<case>-<stage>-<display|limited>.json`, one `session.history` page each:

- `on` / `off`: the runner's cut forced on, or left off (the shipped rule, which discards a
  result over 65,536 bytes as a `tool_result_too_large` error).
- `display`: `session.history {"form": "display"}`.
- `limited`: the same with the display limits apps use,
  `{"arguments_bytes": 2048, "result_bytes": 16384, "error_result_bytes": 65536}`.
- `<stage>`: `first`, read right after the turn whose tool call got the case's reply;
  `restart`, read after the module restarted and the session took one more turn
  ("Reply with done."), which shows the stored cut result and its `cut` fact again.

`SHA256SUMS` covers every other file, this README included.

## Cases

The shared-limit cases, on every host whose tool the model calls with that reply
(`cut_case_reply` in `tests/support/runner_fakes.rs`):

- `bytes`: one text part of 51,201 `x` (one byte over the 51,200-byte limit).
- `lines`: one text part of 2,001 `a\r\n` lines (one line over the 2,000-line limit).
- `error`: a failed reply (`isError`, `errorCode: echo_failed`) of 70,000 `z`.

Hosts and stages:

| host | cases | stages | how it was recorded |
| --- | --- | --- | --- |
| `opencode2` | bytes, lines, error | first, restart | OpenCode 2.5.1; `real_opencode2_records_the_cut_sample_sets` |
| `pi-idle`, `pi-busy` | bytes, lines, error | first only | Pi 1.10.0; `real_pi_records_the_cut_sample_sets` |
| `claude-code` | see below | first, restart | Claude Code 2.1.353; `tests_claude_code_real::error_limit` |
| `antigravity` | bytes, error | first only | Antigravity 1.5.29; `real_antigravity_records_the_cut_sample_sets` |

`pi-idle` and `pi-busy` were the earlier set's two ways of restarting a Pi session: while it
was idle, and while a second turn ("HOLD_TURN replay across a restart", send `across`) was
held at the model across the restart. This set has no Pi restart pages: once a turn has
called a plan tool, the test can't let the module instance go (the old instance keeps
holding the store, the same with a full stop). Each `pi-idle` and `pi-busy` first page here
comes from a session of its own and the two are recorded the same way.

Antigravity has first pages only, and no `lines` case.

Claude Code's cases test its own limit for failed results: Claude Code shortens a failed
result made only of text past 11,024 UTF-16 code units, so with the cut on the runner cuts
such a result, and a refusal as Claude Code receives it, to that limit first.

- `failed-11025`, `failed-20000`: a failed reply of that many `a` (one line). With the cut
  on, the model receives exactly 11,024 units: the kept text, Claude Code's `\n` joiner and
  the note part. `off-claude-code-failed-11024` and `off-claude-code-failed-11025` are the
  control with the cut off: 11,024 units pass whole, and 11,025 come back shortened by
  Claude Code itself.
- `refusal`: a provider refusal whose message is 3,000 lines of `ab"c<BEL>d`. Claude Code
  receives the refusal as JSON, where each line takes 14 units, so the message is cut until
  the JSON fits.
- `fallback`: a refusal whose `detail` alone is longer than the limit, so no cut of its
  message fits. Its message becomes `The tool's error message was too long to show.` and
  the note, counting every line and byte as left out, and its `detail` is dropped.

## Changes from v1

Re-check these:

- The note starts its own line. A note part now begins with `\n` when the last kept text
  part doesn't already end a line, so where a host joins parts with no separator (Pi, the
  display row's `content`) the note follows on a line of its own; where a host joins them
  with `\n` (OpenCode 2's error message, Claude Code) a blank line now comes before it.
- The note says `1 byte` for a single byte (was `1 bytes`), and `1 more line ... was`
  for a single line (v1 still had `1 more lines ... were`).
- New hosts: Claude Code (including its own limit for failed results) and Antigravity.
- A Claude Code failed result's `cut` fact: the runner now binds the cut counts of a call
  whose provider answered with an error result to the failed result Claude Code stored.
- No Pi restart pages (see above). Paths of the machine the pages were recorded on are
  written as `/scratch`.

## Recording again

Set `THALAMUS_TOOL_RESULT_ERROR_SAMPLES` to an empty folder and run the recorders named
above with the hosts the repository's worker guide stages (OpenCode 2.5.1, Pi 1.10.0,
Claude Code 2.1.353, offline Antigravity 1.5.29 with `THALAMUS_TEST_HOLDER_IMAGE`), with
`--run-ignored only`. Each writes into `thalamus-read-cut-v2/` and
`thalamus-display-cut-v2/` under that folder. Other ignored tests write other samples to
the same variable; take only those two folders. Publish a new version beside this one
rather than editing it.
