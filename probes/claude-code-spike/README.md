# Claude Code 2.1.318 probe

Measurements of what Claude Code 2.1.318 offers a runner that hosts it
headless: whether a plugin with function hooks (a "mod") loads in `claude -p`,
what its compaction hook can do, how the session file relates to the requests
on the wire, how stream-json control works, how far the tool and prompt
surface can be narrowed, and which setting caps the context window. The
findings are written up in
`.cortexkit/internal-docs/investigations/claude-code-2.1.318-spike.md`
(internal docs are carried outside Git).

Nothing here is runner code. Nothing here talks to Anthropic, except
`real-haiku.sh`, which the operator runs by hand.

## Files

| File | What it is |
| --- | --- |
| `standin.py` | A stand-in for the Anthropic Messages API: scripted streamed replies (tool calls, thinking blocks, chosen token counts, held replies), and a record of every request together with the session files as they stood when it arrived. |
| `probe.py` | Runs Claude Code against the stand-in, one scenario per folder, each with its own HOME, XDG folders, TMPDIR and CLAUDE_CONFIG_DIR. |
| `reader.py` | Rebuilds each model request from the session file's request journal (`api-request`, `api-request-blob`, `api-request-shape` entries), the way 2.1.318 writes it. |
| `analyze.py` | Turns a `probe.py` output folder into the text the report quotes. |
| `mod/` | The mod: `hooks/hooks.json` names `hooks/mod.mjs`, which records hook events to files and answers `session.compact` in one of several modes (see the comment at its top). |
| `mcp_stub.py` | A one-tool MCP server (`echo`) standing in for a plan's tools. |
| `mcp_dynamic.py` | An MCP server whose tool list changes on cue and that sends `notifications/tools/list_changed`, over stdio or streamable HTTP (with or without a GET event stream), for the parity spikes. |
| `run-linux.sh` | Installs `@anthropic-ai/claude-code@2.1.318` into a temporary folder, runs `probe.py` and `analyze.py`, and packs the result. |
| `run-parity-linux.sh`, `analyze_parity.py` | The parity spikes: MCP tool-list changes (`mcp-*`), a model and effort switch from the mod's `turn.step` hook (`stepmodel`), and image and document blocks on stdin (`media*`). The script stages the pinned binary with `probes/claude-code-linux/fetch.sh`, runs those scenarios and summarises them. The findings are in `.cortexkit/internal-docs/investigations/claude-code-2.1.318-parity-spikes.md`. |
| `real-haiku.sh`, `real_haiku.py`, `recording_proxy.py` | The real-model check, run by hand on a machine where Claude Code is signed in. |
| `check-real-haiku-plumbing.sh` | Runs `real-haiku.sh` against the stand-in on a build machine, to test its plumbing without a real model. |

## Running the stand-in probe

On a Linux machine with Node 22+, npm and Python 3.10+ (network only for npm):

```sh
probes/claude-code-spike/run-linux.sh /tmp/ccspike-out.tar.xz            # every scenario
probes/claude-code-spike/run-linux.sh /tmp/out.tar.xz compact- auto-      # scenarios by name prefix
```

The tarball holds one folder per scenario (`runs/<name>/out/`): the requests
the stand-in received (`requests.jsonl`), Claude Code's stream-json output and
debug logs, the mod's event files, the final session files, a timeline of
when the session file grew (`file-timeline.jsonl`), and `runs/analysis.txt`.
Scenario names are listed in `scenarios()` in `probe.py`; the `types`
scenario has Claude Code write the mod API's TypeScript declarations
(`out/types/claude-code/index.d.ts`), which are Claude Code's own and are not
committed here.

Every run uses a dummy API key, a loopback ANTHROPIC_BASE_URL and fresh config
folders, so the captures hold no personal data. They do hold temporary paths
and generated ids.

The parity spikes run the same way:

```sh
probes/claude-code-spike/run-parity-linux.sh /tmp/parity.tar.xz           # mcp-, stepmodel, media
probes/claude-code-spike/run-parity-linux.sh /tmp/out.tar.xz stepmodel     # by name prefix
```

## Running the real-model check

On a machine where Claude Code 2.1.318 is installed and signed in:

```sh
probes/claude-code-spike/real-haiku.sh
```

It sends about four small Haiku 5.5 requests. Its header says what it checks
and why the stand-in cannot. Its records stay in the scratch folder it prints;
they hold the prompts and replies, so they are not for committing.
