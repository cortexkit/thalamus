# Claude Code 2.1.318 captures

Recorded on the Linux build server with Claude Code 2.1.318 (the pinned linux-x64 binary,
sha256 `708c77b2…49ebf0bd`) against the spike's stand-in Anthropic server
(`probes/claude-code-spike/standin.py`), with a placeholder API key, a private HOME and
config folder under `/tmp/ccx`, and the spike's one-tool MCP server serving `echo` as
the MCP server `thalamus`. No real account, credential or model was involved.

- `session-2.1.318.jsonl`: the session file Claude Code wrote for one session: a turn
  with one tool call, a turn steered while its first request was held, a turn
  interrupted while its request was held, then the process closed, the session resumed
  with `--resume`, and one more turn.
- `wire-2.1.318.json`: the `messages` array of each of the six model requests the
  stand-in received for that session, in arrival order, exactly as sent (cache markers
  included).
- `stdout-2.1.318.jsonl`: what the first process printed on stdout, one event a line,
  with each line the capture wrote to its stdin in between as `{"_sent": <line>}`.

The session file's request journal must rebuild each request's messages; the tests in
`claude_code/journal.rs` check that against `wire-2.1.318.json`.
