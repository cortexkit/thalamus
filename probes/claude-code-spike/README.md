# Claude Code 2.1.318 probe

Measurements of what Claude Code 2.1.318 offers a runner that hosts it
headless: whether a plugin with function hooks (a "mod") loads in `claude -p`,
what its compaction hook can do, how the session file relates to the requests
on the wire, how stream-json control works, how far the tool and prompt
surface can be narrowed, and which setting caps the context window.

Nothing here is runner code. Nothing here talks to Anthropic, except
`real-haiku.sh`, which the operator runs by hand.

## Files

| File | What it is |
| --- | --- |
| `standin.py` | A stand-in for the Anthropic Messages API: scripted streamed replies (tool calls, thinking blocks, chosen token counts, held replies), and a record of every request together with the session files as they stood when it arrived. |
| `probe.py` | Runs Claude Code against the stand-in, one scenario per folder, each with its own HOME, XDG folders, TMPDIR and CLAUDE_CONFIG_DIR. |
| `reader.py` | Rebuilds each model request from the session file's request journal (`api-request`, `api-request-blob`, `api-request-shape` entries), the way 2.1.318 writes it. |
| `analyze.py` | Summarizes the observations in a `probe.py` output folder. |
| `mod/` | The mod: `hooks/hooks.json` names `hooks/mod.mjs`, which records hook events to files and answers `session.compact` in one of several modes (see the comment at its top). |
| `mcp_stub.py` | A one-tool MCP server (`echo`) standing in for a plan's tools. |
| `mcp_dynamic.py` | An MCP server that changes its tool list on cue and sends `notifications/tools/list_changed` over stdio or streamable HTTP (with or without a GET event stream). |
| `run-linux.sh` | Installs `@anthropic-ai/claude-code@2.1.318` into a temporary folder, runs `probe.py` and `analyze.py`, and packs the result. |
| `run-parity-linux.sh`, `analyze_parity.py` | Probes MCP tool-list changes (`mcp-*`), a model and effort switch from the mod's `turn.step` hook (`stepmodel`), and image and document blocks on stdin (`media*`). The script runs and summarises those scenarios with the supplied Claude Code binary. |
| `real-haiku.sh`, `real_haiku.py`, `recording_proxy.py` | The real-model check, run by hand on a machine where Claude Code is signed in. |
| `check-real-haiku-plumbing.sh` | Runs `real-haiku.sh` against the stand-in on a build machine, to test its plumbing without a real model. |

## Running the stand-in probe

On a Linux machine with Node 22+, npm and Python 3.10+ (network only for npm):

```sh
probes/claude-code-spike/run-linux.sh /tmp/ccspike-out.tar.xz            # every scenario
probes/claude-code-spike/run-linux.sh /tmp/out.tar.xz compact- auto-      # scenarios by name prefix
```

The tarball holds one folder per scenario (`runs/<name>/`) and a shared
`runs/analysis.txt`. Each scenario's `out/` holds the stand-in's requests
(`requests.jsonl`), Claude Code's stream-json output and debug logs, the probe
plugin's event files, and the session-file timeline (`file-timeline.jsonl`).
The final session files are under the scenario's `home/cfg/projects/`.
Scenario names are listed in `scenarios()` in `probe.py`; the `types`
scenario has Claude Code write the mod API's TypeScript declarations
(`out/types/claude-code/index.d.ts`), which are Claude Code's own and are not
committed here.

Each scenario uses fresh config folders and points Claude Code at the loopback
model stub with `ANTHROPIC_BASE_URL` and a dummy API key. The tarball contains
unredacted output, including temporary paths and generated IDs. Review it before
sharing.

For the parity spikes, supply an independently obtained and verified Claude Code
2.1.318 Linux binary as `CLAUDE_BIN`; the current Linux fetcher does not stage it.
Set `CC318_BIN` to its absolute path, then run:

```sh
CLAUDE_BIN="$CC318_BIN" probes/claude-code-spike/run-parity-linux.sh /tmp/parity.tar.xz        # mcp-, stepmodel, media
CLAUDE_BIN="$CC318_BIN" probes/claude-code-spike/run-parity-linux.sh /tmp/out.tar.xz stepmodel  # by name prefix
```

## Running the real-model check

On a machine where Claude Code 2.1.318 is installed and signed in:

```sh
probes/claude-code-spike/real-haiku.sh
```

It sends about four small Haiku 5.5 requests. Its header says what it checks
and why the stand-in cannot. Its records stay in the scratch folder it prints;
they hold the prompts and replies, so they are not for committing.
