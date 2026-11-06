# Thalamus Pi bridge extension

Plain ESM with no install or build step. Pi **1.3.0** loads `index.mjs` as an
extension (`--no-extensions --extension <dir>/index.mjs`); the entry and its sibling `mc-ui/`
directory are staged together. It uses a loopback HTTP bridge to connect to
Thalamus's harness module, the local service that launches and governs Pi sessions. The bridge
admits a session before prompts, allows or refuses model/tool calls, and reports Pi host events
back to that service.

On Pi a handler that throws in `context` or `before_provider_request` does **not** stop the
provider request; only `ctx.abort()` does. Every bridge gate therefore turns every failure, its own
exceptions included, into an abort. The extension registers:

- launch settings read once at load: the token from the descriptor named by
  `THALAMUS_BRIDGE_TOKEN_FD`, which is then closed, and every `THALAMUS_BRIDGE_*` variable removed
  from the environment so the model's shell tools cannot inherit it;
- admission on `session_start`, joined by any gate that races it;
- a per-step model-send fence in `context` and a dispatch fence in
  `before_provider_request` that abort unless this step has both a module allow and its matching
  step identifier;
- a per-call initiation gate in `tool_call` that blocks on any failure;
- best-effort observations (`session_start`, `message_end`, `turn_end`, `agent_settled`,
  `tool_result`, `session_shutdown`) in one bounded queue with explicit loss reporting;
- the `/thalamus-notice <delivery id>` command, which fetches the notice bytes from the module and
  adds them with `pi.sendMessage`;
- a seam for the native-tool lane (AFT's tools registered with `pi.registerTool`), left off by
  `index.mjs` until that lane is built and confirmed by its owner.

## Files

| File | Role |
|---|---|
| `index.mjs` | Pi entry: selects head mode without launch variables, otherwise lifecycle or bridge. |
| `head/bootstrap.mjs` | Pi head safety checks and session attachment, without persona selection. |
| `head/connect.mjs` | Private discovery and session-bound `pi/open` connector interface. |
| `launch.mjs` | Token descriptor read and environment scrub. |
| `bridge.mjs` | Admission, model/tool fences, observe queue and notice command. |
| `transport.mjs` | v2 envelope over loopback HTTP; a copy of the OpenCode plugin's, kept identical in its rules. |
| `check.mjs` | Syntax check of the bridge extension files. |
| `test/unit.test.mjs` | `node:test` suite against a fake module and a fake Pi runner with Pi's measured fail-open semantics. |
| `test/live.py` | Local-only test with real Pi 1.3.0, the probes' mock provider and a fake module. |
| `test/fixtures/sabotage.mjs` | Test-only extension the live test loads first to make the bridge's own code throw. |
| `test/mc-ui.test.mjs` | UI controller tests for the authenticated module screens. |

## Verification

From the repository root, with Node 22 or newer (no package install):

```sh
node --version
node pi-extension/thalamus/check.mjs
node --test pi-extension/thalamus/test/head-bootstrap.test.mjs pi-extension/thalamus/test/head-connect.test.mjs pi-extension/thalamus/test/unit.test.mjs pi-extension/thalamus/test/mc-ui.test.mjs pi-extension/thalamus/test/lifecycle.test.mjs pi-extension/mc-ui/grammar.test.mjs
```

## Pi heads

A Pi head runs only as a hosted head: the Pi heads module starts
`pi --mode rpc --session <file> --no-extensions -e <this extension> -e <anthropic-auth>` and
holds Pi's RPC pipe. The module reads from Pi's own RPC events whether a turn runs
(`agent_start`, `agent_settled`, and `get_state` at attach), stops a turn (`clear_queue`, then
`abort`), and sets each run's model (`set_model`, `set_thinking_level`). This extension carries
everything about messages: deliveries of both kinds (plain prompts, and template sends Pi stores
as its own extension messages), each request's render from the compaction plan, the plan's tools
and system text, and the attach.

The module gives the Pi it starts a launch token in `THALAMUS_HEAD_LAUNCH`. Bootstrap takes it
once at load, removes it from the environment so Pi's tools don't inherit it, and names it in
the attach, which ties the session to that Pi's RPC pipe. A Pi without a token doesn't attach.
The attach reply must say `run_control: "rpc"`; from a module that doesn't, the extension
refuses to attach and asks Pi to shut down, since that module would expect the extension to
report and stop turns. A Pi whose attach the module refuses, or that hasn't attached 30 s after
it started, is stopped by the module. A stop clears Pi's queue first; the watch row then names
the deliveries it cleared (`cleared`), which Pi never stored, so the deliveries after them go
out.

With no managed-launch variables, the entry selects head mode. A malformed launch descriptor
still selects the fail-closed bridge path; it never falls back to head discovery. Lifecycle and
bridge admission are unchanged. Head mode accepts Pi **1.3.0, 1.4.0 and 1.5.0** only, reads Pi's
effective settings at `session_start`, and requires `compaction.enabled: false` and
`cacheWarming: "off"`.
Pi exposes no public version getter, so bootstrap reads the executing npm CLI's package metadata
(the source of Pi's `VERSION`), resolving launcher symlinks first. Unknown layouts, including
bundled executables without that metadata, don't attach rather than guessing a version.
It never registers a `--persona` flag: the CortexKit core orchestrator selects the agent, persona
and plan by the session's project (or supplies generic assistant instructions and tools).

Before opening, it refuses standalone Magic Context's `ctx_reduce`, `ctx_expand`, `ctx_search`,
`ctx_memory` and `ctx_note` tools, `/ctx-*` commands, and Magic Context source paths. It also
conservatively refuses Magic Context paths in settings' `extensions` and `packages`, including
configured-but-disabled or failed-to-load plugins. This false positive is intentional: no attach
is safer than allowing two compactors on one session. The warning names the detected
tool, command or path so it can be removed or disabled. Safety and discovery failures leave the
session unattached with one warning, without aborting turns or installing bridge fences; the
module then stops that Pi.

The check runs at `session_start`, not at extension load. In both supported releases the default
SDK awaits resource loading before building the session ([sdk.js:78–81](https://unpkg.com/@earendil-works/pi-coding-agent@1.3.0/dist/core/sdk.js));
`AgentSession` builds its extension runner from the loaded extension set before `bindExtensions`
emits `session_start` ([1.3.0:2650–2653,2948–2959](https://unpkg.com/@earendil-works/pi-coding-agent@1.3.0/dist/core/agent-session.js),
[1.4.0:2679–2682,2977–2988](https://unpkg.com/@earendil-works/pi-coding-agent@1.4.0/dist/core/agent-session.js)).
Consequently a standalone plugin loaded after Thalamus is still visible to the safety check.

The connector's only operations are `open(payload)` and `close()`. The default reads
`$THALAMUS_HEAD_DISCOVERY_FILE`, or `$XDG_RUNTIME_DIR/thalamus-pi-heads.json`, falling back to
`~/.local/share/cortexkit/thalamus-pi-heads.json`. The module must publish a regular, non-symlink
file atomically, mode **0600** owned by the current user on Unix, or a protected owner-only DACL
on Windows. The JSON format is:

```json
{"version":1,"origin":"http://127.0.0.1:12345","token":"opaque-per-boot-token"}
```

The module rotates the token on each boot and must restrict its routes to the one session the
credential opened. This extension supplies the client, not the module endpoint or server-side token
binding. Same-user shell tools can read the discovery file; the token is not a process identity
proof. Authentication stays inside the connector so a stronger bind proof can replace it later.
Only numeric IPv4/IPv6 loopback origins are accepted; redirects, oversized replies and waits over
five seconds are refused. `POST /pi/open` uses bearer authentication, a protocol-4 envelope
(`protocol_version`, `request_id`, `session_id`) plus `session_file`, `cwd`, `pi_version`,
`launch` (the launch token) and `model` (Pi's `{provider, id, api}`, or null). No persona is
sent. Its correlated response carries the harness runner's initial state (lineage, first
ordinal, acknowledged cursor, bounds, frozen system text and tool definitions) and
`run_control`. Bootstrap retains that response for subsequent head features.

For a session whose plan names a compaction provider, each model request first asks the module
(`POST /pi/step`), which runs the session's compaction and answers the request's render plan; the
request is rendered from Pi's journal under that plan, or refused. When the module asks for a
compaction marker, Pi writes it as its own compaction entry at the next turn boundary. Pi's own
compactions of such a session are refused.

# Magic Context UI surfaces (default off)

When explicitly enabled, the UI controller registers `/ctx-status`, `/ctx-recomp`, `/ctx-rescore`,
`/ctx-wrapup`, `/ctx-flush`, `/ctx-dream`, `/ctx-embed`, and Pi-only `/todos` as
native commands, never tools or prompts. The production entry leaves `enabled`
false: the UI controller registers nothing, leaving Pi's existing command list and
presentation unchanged. Turning the commands on leaves the model-step gates
unchanged.

`../mc-ui/controller.mjs` exports the opt-in, fake-backed controller for integration
tests. `enabled`, presentation `mode` (`tui`, `rpc`, `headless`), and the independently
gated `persistEntries` must be explicitly supplied. The existing launch settings/private-pipe
credential are reused; all reads, actions, binding lookup, events, and receipts go
through the authenticated module endpoints. No MC database or private module is
loaded. The controller revalidates `/bridge/v2/ui/binding` before every read/action;
if the current directory resolves to a different folder than the admitted project
root, the command refuses with `scope_missing` ("Magic Context is not connected to
the current project"). Two spellings of the same folder, such as macOS's `/var/...`
and `/private/var/...`, count as the same. Directory/session/epoch/generation changes invalidate previews, rather than
falling back to the startup project. A different project needs a new module binding.

## Native presentation and release limitations

TUI presentation uses footer components, overlays, notifications, and optional
`pi.appendEntry("ctx-status", data)` plus `registerEntryRenderer`. These are
non-message custom entries, not `sendMessage`, `display:false`, or a model-facing
notice. RPC preserves structured title/text/level, `rpcDisplay` and `details` in
command output; the native RPC fallback is `ctx.ui.notify`. Headless text goes to
stderr as a `ctx-status` JSON record, not RPC stdout or model history. `/todos`
requires UI, labels source/generation, groups known items by state, and reserves
“no todos” for a known empty snapshot. Unknown, disabled, paused, unavailable and
stale reads stay visibly distinct. The footer's context-pressure figure comes only
from Magic Context's own reading; when it provides none it shows unknown,
never a calculated zero.

Saving results as entries in Pi's session (`persistEntries`) stays off until a run
with real Pi 1.3.0, in both TUI and RPC mode, confirms that such entries never
reach the next model request or change Pi's title and input counts.
The JS tests exercise the native API boundary with separate TUI and RPC fakes;
they do not claim those real-host measurements. The pinned Pi executable is not
included in this repository. The safe fallback is native notification/text, never
a chat message or a model turn.

Push uses bounded NDJSON, deduplicates event IDs, and resumes after the last
acknowledged sequence. A receipt follows display or durable append, not receipt of
bytes. Failed presentation remains unacknowledged. Old targets/withdrawals are
suppressed; the module owns sender-currentness validation. A gap in the event sequence
numbers is announced, and the controller then rereads the status and job state from
Magic Context; disconnect marks reads stale and reconnects without
inventing completion. Durable event IDs live in the same native result entry as
the result, so a restarted controller can deduplicate them. Interactive dream
detaches after admission; RPC/headless waits on terminal push while model hooks
remain independent. Dream, full/partial recomp and wrapup require explicit
support from Magic Context; otherwise they refuse by name.

`/ctx-flush` asks Magic Context to apply queued drops. Its immediate reply is
**pending**: `{pending:{count,tag_ids},job_id,
obligations:["materialize","history_refresh","system_refresh"]}`. The named
`applyFlushObligationsToAdapter` function relays `{job_id,obligations}` through
`mc.flush_handoff`, then the controller reads the job until `drained {count}` or
`superseded`. It never changes a host provider request, reports a synchronous reply
as “flushed”, or claims that Pi already rebuilt history. The module serves
`/bridge/v2/ui/binding`, and the test fake answers `mc.flush_handoff`; the Pi tests
use a stub transport with the same request and reply shapes.

## MC UI checks

Run the existing CI gates, then the new tests:

```sh
node pi-extension/thalamus/check.mjs
node --test pi-extension/thalamus/test/unit.test.mjs
node --test pi-extension/thalamus/test/mc-ui.test.mjs pi-extension/mc-ui/grammar.test.mjs
```

CI runs all three test files.
The new suite also loads
the staged extension, so missing imports and syntax errors in the UI modules fail.

Stage **both** `pi-extension/thalamus/` and its sibling `pi-extension/mc-ui/`.
The packaged `mc-ui/grammar.mjs` is byte-identical to the shared OpenCode grammar;
a test enforces this and loads the extension from a temporary standalone layout
without OpenCode files. Staging only `thalamus/` no longer suffices.
