# Thalamus Pi bridge extension

Plain ESM with no install, build or package dependency. Pi **1.3.0** loads `index.mjs` as an
extension (`--no-extensions --extension <dir>/index.mjs`); the directory imports nothing outside
itself, so the module can stage it anywhere. It uses a loopback HTTP bridge to connect to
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
- receipt-free MC system preparation in `before_agent_start`, a per-step model-send fence in
  `context` and a dispatch fence in `before_provider_request` that aborts unless this step has
  both a module allow and an MC-checked managed system prompt (when the MC lane is active);
- a per-call initiation gate in `tool_call` that blocks on any failure;
- best-effort observations (`session_start`, `message_end`, `turn_end`, `agent_settled`,
  `tool_result`, `session_shutdown`) in one bounded queue with explicit loss reporting;
- the `/thalamus-notice <delivery id>` command, which fetches the notice bytes from the module and
  adds them with `pi.sendMessage`;
- `session_before_compact` cancel, only when the launch says Magic Context owns history;
- the Magic Context lane, loaded only when the launch sets `THALAMUS_MAGIC_CONTEXT_HOST_RUNNER`
  and the module's admission reply names MC's pinned Pi host runner (see below);
- a seam for the native-tool lane (AFT's tools registered with `pi.registerTool`), left off by
  `index.mjs` until that lane is built and confirmed by its owner.

## Files

| File | Role |
|---|---|
| `index.mjs` | Pi entry: takes launch settings, builds the bridge, registers it. |
| `launch.mjs` | Token descriptor read and environment scrub. |
| `bridge.mjs` | Admission, fences, tool gate, observe queue, notice command, compaction veto, seams. |
| `transport.mjs` | v2 envelope over loopback HTTP; a copy of the OpenCode plugin's, kept identical in its rules. |
| `magic-context.mjs` | Loads MC's Pi adapter from the binding, binds context messages to journal entries, runs the pass, fallback and completion rules. |
| `mc-relay.mjs` | MC calls over the module's relay endpoint; byte-identical to the OpenCode plugin's (a test enforces it). |
| `journal.mjs` | The one journal owner per session behind MC's `reloadSession`; refuses an incomplete compaction and restores the leaf when Pi's write fails. |
| `mc-material.mjs` | Exact system strings from every Pi 1.3.0 built-in API payload; complete sent-tool material remains `openai-completions` only. |
| `mc-host-facts.mjs` | The `provider_response` facts MC's Pi adapter accepts, from Pi's own events. System prompts use the receipt-free prepare/check API, never host facts. |
| `mc-marker.mjs` | When the extension may ask MC to move Pi's native compaction boundary, and with what. |
| `check.mjs` | Syntax check of every file. |
| `test/unit.test.mjs` | `node:test` suite against a fake module and a fake Pi runner with Pi's measured fail-open semantics. |
| `test/magic-context.test.mjs` | The Magic Context lane against a fake module relay, a stand-in host runner and a Pi-shaped journal. |
| `test/live.py` | Local-only test with real Pi 1.3.0, the probes' mock provider and a fake module. |
| `test/fixtures/sabotage.mjs` | Test-only extension the live test loads first to make the bridge's own code throw. |
| `test/fixtures/pi-1.3.0-request.json` | Two model steps recorded from real Pi 1.3.0 and the mock provider: `context`, the `before_provider_request` body (identical to what the provider received) and `message_end`. |

System-prompt extraction follows each provider's Pi 1.3.0 payload shape; the source map and field paths are listed in `docs/harness-bridge-protocol.md`. The lane passes the complete ordered system-block list to Magic Context without joining or normalizing it; a request is accepted only when exactly one block matches the prepared prompt and no other block contains the prepared prompt, original host prompt or MC head marker. Only `openai-completions` exposes complete tool definitions for the native compaction marker; other APIs return system text without tool data, so their requests cannot advance Pi's native compaction marker.

## Verification

From the repository root, with Node 22 or newer (no package install):

```sh
node --version
node pi-extension/thalamus/check.mjs
node --test pi-extension/thalamus/test/unit.test.mjs pi-extension/thalamus/test/magic-context.test.mjs
```

## Magic Context lane (default off)

The module turns it on with `pi.mc_lane` (which needs `mc_relay`). Pi then runs with its own
compaction off and `THALAMUS_MAGIC_CONTEXT_HOST_RUNNER` set; admission returns a `harness:"pi"`
binding, and the extension imports `createPiBridgeAdapter` from the binding's absolute
`host_runner`: MC's built `@cortexkit/pi-magic-context/host-runner` export, never a copy. Every
adapter call travels through the module's MC relay. Each model step binds Pi's context messages
to their real journal entries and sends MC's view; any failure aborts the step, and only a
non-relay MC failure may send a fallback MC admits. The protocol, refusal codes and the local
real-Pi command are in `docs/harness-bridge-protocol.md` ("Pi Magic Context").

With the lane on, the extension installs MC's system prompt before the agent starts, checks the
actual provider body's ordered system blocks before every send, and refuses on a mismatch, missing or
failed preparation/check, or the bridge's one-second deadline. Preparation must run after other
prompt-mutating extensions; the dispatch check must run after payload-mutating extensions.
The module's controlled launch uses `--no-extensions` and loads this bridge alone, so neither a
later prompt writer nor a later payload writer can silently invalidate those bytes. Tool-loop
steps share one agent run's preparation but check their own payload; `agent_settled` ends that
run's authorization. A confirmed `session_switch` clears only the outgoing session, never a
canceled `session_before_switch`. The "Model step" section of `docs/harness-bridge-protocol.md`
cites Pi 1.3.0's preparation-before-agent and context-before-provider ordering.

Oh My Pi must omit `systemPromptOptions` and the live renderer and return `{systemPrompt}` only
when MC's `force` is true. The Oh My Pi harness crate is not wired to Magic Context; this
extension does not invent structured prompt options for hosts that supply none.

The extension also reports host facts and drives Pi's native compaction marker
("Pi Magic Context host facts and native marker" in the same document): each finished response's
outcome and provider meters (a zero
prompt total is never a reading), and, only once MC's receipt records a durably applied view
covering the cut and the request's material is complete, MC's marker owner writes one
complete compaction entry through `journal.mjs`. Pi 1.3.0 has no todo surface, so no todo
fact is sent. These post-check observations cannot stop or delay a turn; system checks can.

The live test is **local-only**. It needs Python 3.9+, `node` on PATH, and the Pi 1.3.0 release
executable named by `THALAMUS_PI_BIN`. A private npm install keeps the run off the operator's
Pi install (the managed `~/.pi/agent/install/releases/1.3.0/node_modules/.bin/pi` also works):

```sh
npm install --prefix "$HOME/.cache/thalamus-pi-1.3.0" @earendil-works/pi-coding-agent@1.3.0
THALAMUS_PI_BIN="$HOME/.cache/thalamus-pi-1.3.0/node_modules/.bin/pi" \
  python3 pi-extension/thalamus/test/live.py
```

It gives every Pi a private HOME, agent directory, session directory and working directory under
one temporary root, an environment built from scratch and the token on an inherited descriptor.
The only model is `probes/pi/mock_provider.py` on loopback, so no model quota is used. It never
reads or writes the operator's `~/.pi` (it compares that config's sizes and mtimes before and
after) and deletes its scratch root. It proves, against real Pi: zero provider requests for each
gate failure (module absent, module dying mid-session, deny, timeout, dropped connection,
malformed, oversized and HTTP-error replies, and the bridge's own exception in each fence), the
tool gate, the token's absence from the model's shell, the notice row's exact bytes and
`details`, and the compaction veto.

Its Magic Context phase loads the lane with a **recording stand-in** for MC's Pi adapter, not
MC: it serves the bound messages unchanged and records what the extension hands it. Against real
Pi it checks that the prepared and checked system is the system text the provider received,
that no legacy `system_prompt` fact is sent, that each
`provider_response` fact carries the provider's own meters and finish reason, that a response
with no provider usage sends none, that the marker material is the received request's system
and tools (none unobserved; the four registered tools Pi does not send are not named), that no
marker is asked for without an applied view, and that with one the compaction lands complete in
Pi's journal and the next request is built from it. It does **not** exercise Magic Context's own
Pi adapter, marker owner or fit check; a run against MC's real adapter and ck-mc is separate
work.
# Magic Context UI surfaces (default off)

When explicitly enabled, the UI controller registers `/ctx-status`, `/ctx-recomp`, `/ctx-rescore`,
`/ctx-wrapup`, `/ctx-flush`, `/ctx-dream`, `/ctx-embed`, and Pi-only `/todos` as
native commands, never tools or prompts. The production entry leaves `enabled`
false: the UI controller registers nothing, leaving Pi's existing command list and
presentation unchanged. Turning the commands on does **not** turn on the Pi Magic
Context lane, which is still off, and leaves the checks around each model step
unchanged.

`../mc-ui/controller.mjs` exports the opt-in, fake-backed controller for integration
tests. `enabled`, presentation `mode` (`tui`, `rpc`, `headless`), and the independently
gated `persistEntries` must be explicitly supplied. There is no environment switch
that quietly enables a real MC lane. The existing launch settings/private-pipe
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
from Magic Context's own reading; when Magic Context gives none it shows unknown,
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
remain independent. MC must advertise dream, full/partial recomp and wrapup
support explicitly; otherwise they refuse by name.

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
ckdev-mutate check
```

CI runs all three test files.
The new suite also loads
the staged extension, so missing imports and syntax errors in the UI modules fail.

Stage **both** `pi-extension/thalamus/` and its sibling `pi-extension/mc-ui/`.
The packaged `mc-ui/grammar.mjs` is byte-identical to the shared OpenCode grammar;
a test enforces this and loads the extension from a temporary standalone layout
without OpenCode files. Staging only `thalamus/` no longer suffices.

## Permanent session deletion

The MC adapter pin is `41a427a7d87aa2a846863ac9bb8a802dd2e787e9`.
Its `onSessionDeleted(sessionID)` removes only the bound conversation's
step-provider state through the module relay. It is best-effort and non-blocking;
a failure logs `THALAMUS_MC_DELETE_FAILED` with fixed reason `delete_failed`.
Non-bridged sessions never call it.

Pi 1.3.0 has no native session-deleted extension event. It offers `session_start`,
`session_before_switch`/`session_switch`, `session_before_fork`/`session_fork`,
`session_before_tree`/`session_tree` and `session_shutdown`. Shutdown (including
reload) and session switching leave resumable sessions, so shutdown only disposes
the adapter and releases its journal owner, never deletes MC conversation state.
The explicit `bridge.sessionDeleted(sessionID)` seam is available for a permanent
deletion signal: deletion reaches MC only when the harness module calls that
seam. Module session-close wiring is not implemented. Historian/dreamer hidden
host lanes are OpenCode-only; Pi has no such child sessions.

The Pi `provider_response` fact and successful `recordProviderUsage` call now
carry the final system strings, visible tool schemas and unobserved tool names
captured at provider dispatch. MC can use an earlier successful provider token
measurement with the same model, system strings, visible schemas and all tool
names to bound the unobserved schemas' token cost. Failed, aborted, missing or
mismatched measurements cannot authorize moving Pi's native compaction boundary.
