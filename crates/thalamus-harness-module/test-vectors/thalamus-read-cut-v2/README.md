# thalamus-read-cut-v2

What a reader is served of a tool result the runner cut (llm-runner CONTRACT §11.3.1), as
`session.read` pages with display facts, recorded on real hosts with the runner's cut
forced on. It replaces `thalamus-read-cut-v1`, which stays as it was. Its sibling set,
`thalamus-display-cut-v2`, holds the display history pages of the same cases, with the
cut off and on, and describes the cases in full.

The runner's cut is still switched off in shipped builds. These pages were recorded with
the cut forced on per runner by a test seam (`Runner::enable_tool_result_cut_for_test`),
built against cortexkit-role-llm-runner 0.10.43.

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
