# Claude Code 2.1.318 request captures

`claude-code-2.1.318-requests.jsonl` holds every request one headless Claude Code
2.1.318 session sent to the spike's stand-in Anthropic server
(`probes/claude-code-spike/standin.py`), one JSON object a line: `seq`, the stand-in's
`kind` (`main` or `compaction-summary`), `method`, `path`, `headers` (the API key
masked by the stand-in) and the exact `body` text.

Captured on the Linux build machine with `@anthropic-ai/claude-code@2.1.318` from npm,
launched the way the runner launches it: `claude -p --input-format stream-json
--output-format stream-json`, `--tools ""`, `--strict-mcp-config`, an MCP server named
`thalamus` offering `echo` and `read_file`, `--allowedTools` for both, `--permission-mode
dontAsk`, `--system-prompt`, the spike's mod, `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`
and `CLAUDE_CODE_ELEGANT_MEADOW=1` (which forces on the request journal Claude Code writes
in its session file, as the runner does), a private HOME and config folder and a dummy
key.
Prompts: one turn calling both tools in parallel (with a thinking block), one turn
calling `echo`, a plain turn, `/compact` (request 6 is Claude Code's own summary
request, which lacks the `claude-code-20250219` beta), and one turn after it.

Nothing in it is personal: the paths are the build machine's temporary folders and the
ids were generated for the run. The capture script is kept outside Git, under
`.cortexkit/scripts/claude-code-gateway-capture.py`; it imports the spike's `probe.py`
and `standin.py`.
