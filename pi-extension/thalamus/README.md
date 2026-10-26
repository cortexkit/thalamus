# Thalamus Pi bridge extension

Plain ESM with no install, build or package dependency. Pi **1.3.0** loads `index.mjs` as an
extension (`--no-extensions --extension <dir>/index.mjs`); the entry and its sibling `mc-ui/`
directory are staged together. It uses a loopback HTTP bridge to connect to
Thalamus's harness module, the local service that launches and governs Pi sessions. The bridge
admits a session before prompts, allows or refuses model/tool calls, and reports Pi host events
back to that service.

On Pi a handler that throws in `context` or `before_provider_request` does **not** stop the
provider request; only `ctx.abort()` does. Every gate here therefore turns every failure, its own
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
| `index.mjs` | Pi entry: takes launch settings, builds the bridge, registers it. |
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
node --test pi-extension/thalamus/test/unit.test.mjs pi-extension/thalamus/test/mc-ui.test.mjs pi-extension/thalamus/test/lifecycle.test.mjs pi-extension/mc-ui/grammar.test.mjs
```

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
