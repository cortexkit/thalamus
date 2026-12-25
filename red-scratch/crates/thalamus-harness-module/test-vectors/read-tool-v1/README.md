# Read tool results in `session.read`

These three files are the complete response bodies from `session.read` on real
hosts running on Linux. The recorder wrote the bodies directly, without
reformatting or redaction. The files were checked for user paths and email
addresses before publication.

| Directory | Host version | Recording test | Source commit |
| --- | --- | --- | --- |
| `opencode2` | OpenCode 2.4.1 | `real_opencode2_read_tool_session_read` | `1df91cb3f66c5cc62dd5c341fdfedc012ecac4e6` |
| `pi` | Pi 1.6.1 | `real_pi_read_tool_session_read` | `1df91cb3f66c5cc62dd5c341fdfedc012ecac4e6` |
| `claude-code` | Claude Code 2.1.332 | `real_claude_code_read_tool_session_read` | `b4effd870affc4d661b3efe408da9f5d5b8690b0` |

Each test supplies a plan with one tool: a stand-in for AFT's file-reading
tool, `read`. A scripted loopback model requests `src/search.rs`, lines 167–169,
and receives three numbered source lines. It then requests the same range in
`missing.rs` and receives a `file not found` error. It finishes with `Done.`
No live model, prefrontal instance, or filesystem read tool is used.

OpenCode stores each result in the assistant's `tool` block, alongside the
call input; the successful output is in `state.content` and the failure has
`state.status: "error"`. Pi stores separate `toolResult` messages keyed to
the assistant's `toolCall` IDs. Claude Code stores `tool_result` blocks in
user messages keyed to the assistant's `tool_use` IDs. The Pi test imports a
session created by a separate Pi process, then reads from the first ordinal
after those setup messages. The other reads start at ordinal 1.

To capture new samples, point `THALAMUS_READ_TOOL_SAMPLES` at a scratch directory
and run the ignored tests with `--features test-support` and the host binaries
named in their ignore messages. To verify the published bytes, run
`sha256sum -c SHA256SUMS` from this directory.
