# thalamus-read-cut-v2.1

What a reader is served of a tool result the runner cut (llm-runner CONTRACT §11.3.1), as
`session.read` pages with display facts, recorded on real hosts with the runner's cut
forced on. It is `thalamus-read-cut-v2` with the two Antigravity pages recorded again;
v2 stays as it was. Every other file is v2's, byte for byte. The sibling set,
`thalamus-display-cut-v2`, holds the display history pages of the same cases, with the
cut off and on, and describes the cases in full; it is unchanged.

The runner's cut is still switched off in shipped builds. These pages were recorded with
the cut forced on per runner by a test seam (`Runner::enable_tool_result_cut_for_test`),
built against cortexkit-role-llm-runner 0.10.43. The Antigravity pages come from
`real_antigravity_records_the_cut_sample_sets`, which writes them under
`$THALAMUS_TOOL_RESULT_ERROR_SAMPLES/thalamus-read-cut-v2/`.

## Changes from v2

Re-check these:

- `antigravity-bytes-first.json` and `antigravity-error-first.json`: the model step that
  calls `echo` now lists the call in `tool_calls` (llm-runner §5), with
  `call_key` `<step id>/<call id>` (the key its display row and dispatch record carry),
  `dispatched_to` (the module the call went to) and `indeterminate`. In v2 the list was
  empty and the call appeared only in `tool_times`.
- Each Antigravity `message` is still the agent's stored step, the `gemini-steps` body
  (§4.4): a reader decodes it with that profile's projection (`display::gemini_steps`),
  as it decodes the other hosts' bodies with theirs. Antigravity declares no
  `call_identity`, so its `tool_times` carry no `call_key` or `schema_pin`.
- The pages are a new recording, so ids, times, call ids, digests and incarnations differ
  from v2's.

## Files

`<host>-<case>-<stage>.json`, each one `session.read {"from_ordinal": 1,
"include_display_facts": true}` page: the session's messages as the host stores them,
with their tool calls and tool times. The cut result is the stored text the host handed
its model, with the runner's note.

| host | cases | stages |
| --- | --- | --- |
| `opencode2` (OpenCode 2.5.1) | bytes, lines, error | first, restart |
| `pi-idle`, `pi-busy` (Pi 1.10.0) | bytes, lines, error | first only |
| `claude-code` (Claude Code 2.1.353) | failed-11025, failed-20000, refusal, fallback | first, restart |
| `antigravity` (Antigravity 1.5.29) | bytes, error | first only |

`first` is read right after the turn whose tool call got the case's reply; `restart` after
the module restarted and the session took one more turn. `pi-idle` and `pi-busy` were the
earlier set's two ways of restarting a Pi session (idle, or with a held turn across the
restart); this set has no Pi restart pages, so each of the two first pages is a session of
its own recorded the same way. See the sibling set's README for each case.

`SHA256SUMS` covers every other file, this README included.

## Changes from v1

Re-check these:

- The note starts its own line: a note part begins with `\n` when the kept text doesn't
  already end a line. OpenCode 2 joins a failed result's parts with `\n` into its stored
  error message, so a blank line now comes before the note there; Pi keeps the parts.
- The note says `1 byte` for a single byte, and `1 more line ... was` for a single line.
- New hosts: Claude Code, whose own limit for failed results the runner now cuts to, and
  Antigravity.
- Pi pages now start at ordinal 1, the session's system entry; v1's started at 2. Paths of
  the machine the pages were recorded on are written as `/scratch`.
- No Pi restart pages.
