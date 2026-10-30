# Thalamus OpenCode v1 bridge

Plain ESM, no install, generated files, package dependencies or user-side build.
OpenCode **1.18.35** loads `index.mjs` as a v1 function plugin. Only the entry
exports a plugin function: OpenCode invokes every function exported from that
file. Load its absolute `file://` URL in the host's `plugin` config array. The launcher supplies
the module origin, session-scoped credential and verified host version through the
`THALAMUS_*` variables.
The bridge registers:

- A single-flight admission handshake on `session.created`, with `chat.message`
  and gate-time fallbacks for resumed sessions and hook races.
- A per-step model-send fence in `experimental.chat.messages.transform`.
- A per-call initiation-policy gate in `tool.execute.before`.
- Best-effort `event`, `chat.message` and `tool.execute.after` observations in one
  bounded queue. Overflow/failure is reported to stderr and cumulative losses are
  attached to later deliveries. Queue loss is explicit, not durable delivery.

Absent/invalid settings, denial, timeout, network/decode failures and local gate
errors refuse rather than silently skip. Model sends have no last-good replay in
this bridge. Owner-supplied system-prompt and status-bar contributions remain deferred. Native
module-provided tool execution is an optional, module-forwarded lane for scoped module-launched
sessions; it is off by default.
The module must not admit policies requiring an absent lane. History contents
are not sent on the model-gate hot path.

**Loader errors are a separate boundary:** a plugin that never loads cannot
fence anything. The module/runner must refuse prompt dispatch until this
session's plugin admission is recorded. The tests here establish the loaded
plugin fence, not the future runner's outer admission check. Other OpenCode
1.x versions are unverified; OpenCode 2.0.26 uses the separate entry below.

## Account routing relay

Bridge setup installs `globalThis[Symbol.for("cortexkit.routing")]` for auth plugins
that look it up at account-choice time. Calling it with an admitted runner-managed
session id returns `{ accountFor, report }`; any other session returns `null`.
`accountFor({provider, modelId})` resolves to an account choice or `null` within
two seconds, including on refusal or transport failure. `report` is fire-and-forget
and never throws. Both use the private bridge credential and the admitted session.
The module relays account observations and releases admissions when their run ends.
The module manifest intentionally omits `role_declarations["routing/v1"].runner`,
which tells routing which wire APIs and authentication methods a runner supports.
Until those names are agreed and the declaration is added, routing's
`account_not_authorized` refusal yields `null` and auth plugins keep their own choice.

## OpenCode 2 entry

OpenCode **2.0.26** refuses the function export above and then keeps running
turns without it, so the same directory carries a second entry. OpenCode 2
resolves `server.mjs` before the directory and ignores `index.mjs` beside it;
the host must name the bridge **directory** in its `plugin` config (a file path
is dropped with only a warning). `server.mjs` exports one default
`{id: "thalamus", setup}` object; `bridge-v2.mjs` and `native-tools-v2.mjs`
reuse `transport.mjs` and the 1.x native-tool factory unchanged. Settings come
from `settingsFromEnv`, exactly as on 1.x.

`setup` registers, fences first and before any network work:

- `session.hook("context")`: the per-step model-send fence. A throw fails the
  step with zero model calls (measured on 2.0.26).
- `tool.hook("execute.before")`: the per-call tool gate. A throw becomes the
  tool's error result and the tool does not run.
- `session.hook("prompt")` and `tool.hook("execute.after")`: best-effort
  observations in the same bounded queue as 1.x (`QUEUE_CAPACITY`). An async
  `ctx.event.subscribe()` iterator starts admission on `session.created`, before
  any prompt. Neither a prompt nor a context step retries failed creation admission.
- With `THALAMUS_NATIVE_TOOLS=true`, native AFT tools through
  `ctx.tool.transform`, each with `codemode: false` (otherwise OpenCode 2 hides
  plugin tools behind its code-mode `execute` tool). A same-name built-in is
  removed, then replaced. Definitions are discovered once per launch.

Module down, timeout, deny, a malformed reply, invalid settings, a full session
table and an exception inside the bridge all throw from both the `context`
fence and the `execute.before` tool gate; neither returns normally.

### 2.x hook payloads

One line per request the bridge sends for session creation, a prompt, one tool call and its
result, in order. `route` is the request path; envelopes (`protocol_version`,
`request_id`, `session_id`, observe `sequence` and `loss`) are as on 1.x and
omitted here. `test/bridge-v2.test.mjs` compares these lines with the bytes
sent. `session.context` lists the ids of the step's messages that carry one,
in order (tool results have no id), and `message_count` counts every message;
a step with no id-bearing message is refused locally. Observe payloads are the
OpenCode 2 hook event as the host passed it.

Creation is an event `{type:"session.created", data:{sessionID:"ses_v2", ...}, ...}`.
It sends the first JSONL line below, with `session_id: "ses_v2"` in the common
envelope and no history or event contents. The remaining lines require that
creation admission to have succeeded; a missed or denied creation leaves the
first prompt fenced. Duplicate creation events do not repeat admission.

```jsonl
{"route":"/bridge/v2/admit","plugin_version":"0.1.0","opencode_version":"2.0.26","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["session.prompt","tool.execute.after"],"native_tools":false}}
{"route":"/bridge/v2/observe","hook":"session.prompt","payload":{"sessionID":"ses_v2","messageID":"msg_user","prompt":{"text":"Fix the failing test"},"delivery":"steer"}}
{"route":"/bridge/v2/hook","hook":"session.context","payload":{"message_ids":["msg_user","msg_assistant"],"message_count":3}}
{"route":"/bridge/v2/hook","hook":"tool.execute.before","payload":{"tool":"shell","call_id":"call_v2","args":{"command":"npm test"}}}
{"route":"/bridge/v2/observe","hook":"tool.execute.after","payload":{"tool":"shell","sessionID":"ses_v2","agent":"build","messageID":"msg_assistant","id":"call_v2","input":{"command":"npm test"},"status":"completed","result":{"content":[{"type":"text","text":"ok"}]}}}
```

`native_tools` is `true` when the native catalog was registered. Not covered
here: OpenCode 2's `title` and `generate` model requests have their own hooks,
which this bridge does not register.


## Verification

From the repository root, with Node 22 or newer (no package install):

```sh
node --version
node opencode-plugin/thalamus/check.mjs
node --test opencode-plugin/thalamus/test/unit.test.mjs opencode-plugin/thalamus/test/native-tools.test.mjs \
  opencode-plugin/thalamus/test/transport.test.mjs opencode-plugin/thalamus/test/bridge-v2.test.mjs \
  opencode-plugin/thalamus/test/native-tools-v2.test.mjs opencode-plugin/thalamus/test/mc-ui.test.mjs \
  opencode-plugin/thalamus/mc-ui/grammar.test.mjs opencode-plugin/thalamus/test/shim.test.mjs
```

The syntax gate prints its Node version and check count. Unit tests use a real
fake-module HTTP server on ephemeral loopback ports; they cover admission,
refusal, deadline/body timeout, unreachable modules, authentication/redirects,
malformed/oversized messages, identity ambiguity, hook races, queue snapshotting,
overflow/loss reporting and bounded session tracking. CI runs only these cheap
Node checks; `check.mjs` is a syntax check, not a TypeScript typecheck (all plugin
sources are JavaScript).

The live test is **local-only**, requires Python 3.9+ and the installed OpenCode
1.18.35 executable on PATH, and uses `Mock` from `probes/opencode/probe.py` as its
only model provider:

```sh
python3 opencode-plugin/thalamus/test/live.py
```

It creates a fresh private host for each of two tests: absent module must produce
zero provider requests plus a visible refusal; admitted module must reach both
admission and the model gate and produce one fake-provider request. The provider
returns `PROBE_DONE` without using a model quota. The positive test also proves
the negative result is not just a broken host/provider configuration.

Each test uses temporary HOME, work, config, state, data and cache directories,
strips inherited OpenCode/bridge configuration, disables default plugins and
updates, configures only the fake provider, and protects the private server with
a fresh password. Plugins are copied to scratch. It neither connects to port
9999 nor reads/writes `~/.config/opencode` or `~/.claude/skills`. Owned host process
groups and HTTP servers stop on success/failure; scratch is deleted. Keep any
captured output outside scratch or build/cache directories if needed for review.
No cargo command is needed.

The OpenCode 2 unit tests drive the entry through a fake 2.x plugin context (a
hook registry, `test/helpers-v2.mjs`) against the same fake module. Its live
test is also **local-only** and is skipped unless `THALAMUS_OPENCODE2_BIN` names
a private 2.0.26 executable fetched with `probes/opencode2/install.sh`:

```sh
sh probes/opencode2/install.sh /tmp/oc2-2.0.26 2.0.26
THALAMUS_OPENCODE2_BIN=/tmp/oc2-2.0.26/darwin-arm64/package/bin/opencode \
  python3 opencode-plugin/thalamus/test/live-v2.py
```

It reuses `probes/opencode2/host.py` (private HOME/XDG/TMPDIR, scripted loopback
model, fresh port, scratch removed, and the operator's own OpenCode listener on
port 9999 checked unchanged, which shows a run neither replaced nor stopped it) and
copies this directory as the plugin. Three tests: the bridge is `active` in
`/api/plugin` and an admitted turn reaches the model once; an unreachable module
fails the execution with `THALAMUS_MODEL_SEND_REFUSED` and zero model requests;
a denied `shell` call returns `THALAMUS_TOOL_REFUSED` and its command does not
run. 2.0.26 lists configured plugins shortly after `/api/info` answers, so the
test waits for `active` before any turn.

## Magic Context native UI (OpenCode 1.18.35, default off)

The module's `mc_ui.enabled` flag, with its scoped `connection_file`, opts the private host into both halves:
`opencode.json` names the server entry with `{mcUi:true}`; a separate, owner-only
`tui.json` names `mc-ui/tui.mjs` with `{enabled:true,stateRoot:...}`. The launcher
sets `OPENCODE_TUI_CONFIG` for its private environment. A separately launched
`opencode attach` must use that same private TUI config; do not load the server
function entry as the TUI entry. Neither entry is enabled by default. OpenCode 2
and Pi do not use this TUI entry.

### Public host APIs versus bridge-owned IPC

OpenCode supplies the server `config` and `command.execute.before` hooks, the
native session directory lookup, and the separate TUI's slots, dialogs, toasts,
command palette and lifecycle. The seven `/ctx-*` metadata entries have empty
prompt templates. The pre-execution hook always throws after handling an MC
command: this pinned host has no `handled` return flag. That throw prevents its
subsequent `prompt()` and history insertion; the headless response contains the
UI result or precise refusal, not an LLM request. Native UI entries never append
chat messages, call tools, or deliver into the session.

The **15-name RPC facade and named action channel are the bridge's own IPC**, not
OpenCode server RPC registration APIs. `mc-ui/ipc.mjs` runs a loopback server with
a random per-launch bearer secret, published only in a 0600 discovery file under
a 0700 launch-state directory. No secret is in a URL. Discovery asks each
candidate about the exact native session and rejects ambiguous ownership. The
TUI uses native `sidebar_content`, OpenTUI's host runtime registry, and native
alert/select/prompt dialogs to present `show-status`, `recomp`, `flush`, `embed`
and `result-dialog` actions. Controls remain discoverable through the native
Magic Context controls palette entry; unsupported buttons have reasons and are
disabled. Native presentation failures are returned, never counted as shown or
silently retried through model history. With no attached native client, formatted
text goes to the server's UI stderr and the command's typed HTTP result/refusal.

Only the authenticated module UI endpoints are used for MC data. Binding is
fetched after native session admission and revalidated on actions/events; native
session directory wins over startup cwd. Equivalent real paths are accepted,
not a different directory. Reads preserve provenance and all JSON fields and
sentinels; unknown, disabled, paused and stale last-known state have different
headings. Session/scope/project/lineage changes invalidate local confirmations;
Magic Context's opaque token binds rescore confirmation to the preview's history
source generation, compartments, protected tail and admitted session generations.

Push is authenticated NDJSON, resumed from the last **acknowledged** sequence.
Event IDs deduplicate replay, including retry after a lost acknowledgement.
Receipts follow actual native display (or headless text write), never receipt of
socket bytes. Events for an older session/scope epoch/project/lineage generation,
and events withdrawn by their sender, are suppressed. Disconnect marks
reads stale; gaps resync canonical reads/jobs and announce unknown missing
outcomes without making up a completion. Stream and command capacity do not hold
the model-send gate.

Flush first displays `flush queued: N pending`. A single named `handoffFlush`
boundary forwards `mc.flush_handoff {job_id,obligations}` to MC's adapter, without
editing any host request. Job reconciliation displays only the actual `drained`
count (which may differ from pending), or `superseded`. The synchronous
`Admission::Completed` tag completes admission, **not** the flush job.

### Deliberate limitations before rollout

- Dream, full/partial recomp and wrapup refuse by name; no legacy fallback starts
  work. Debug memory and heap are unsupported. Real MC capability conformance is
  still required before enabling this fake-backed UI lane.
- This host integration advertises **no persisted chat-result capability**. All
  native results use dialogs/text, never ordinary chat. Dedup/cursor state is
  launch-process-local; durable unacknowledged custody remains in the module.
  A bridge crash between ephemeral display and ack can replay that display; no
  crash-proof native-result persistence or exactly-once toast claim is made.
- `toast-duration` uses the finite 5000 ms fallback. Release metadata comes from
  cached negotiation. `mark-announced` explicitly refuses until the module
  exposes the shared atomic seen-version state; this bridge does not invent a
  host-local dismissal file or touch MC's database.
- The pinned TUI compatibility loader may warn when it probes the server-only
  function entry as an object. The separate `{tui}` entry still renders its native
  sidebar and result; the live attached test requires terminal-rendered result
  bytes and a shown receipt, rather than treating plugin load as presentation.

### UI verification

The CI Node suite also needs these two enumerated paths:
`opencode-plugin/thalamus/test/mc-ui.test.mjs` and
`opencode-plugin/thalamus/mc-ui/grammar.test.mjs`. `check.mjs` includes their syntax
and all UI implementation files. Run the CI suite plus these paths, not a bare
package runner. The fake-backed tests exercise authenticated HTTP module shapes,
attached native IPC receipts, headless output, routing/parser refusals, native
failure, replay/currentness, source-bound confirmation and pending/drained flush.
Rust tests exercise the real module binding/request/stream/ack endpoints and the
fake adapter hand-off.

The optional local-only proof runs a pinned host with isolated HOME/XDG/config,
fresh loopback ports, a fake HTTP module and fake model, and captures the next
serialized provider request without reading operator sessions or configuration:

```sh
python3 opencode-plugin/thalamus/test/mc-ui-live.py
```

The attached test requires PTY access (worker native sandboxes may deny it). It
waits for the authenticated native attachment before publishing a completion,
then requires both rendered terminal result bytes and the module's shown receipt.
The headless test submits all seven commands, checks zero provider calls, then
checks the next genuine provider request excludes command/result bytes. Retained
fake-only evidence is under `.cortexkit/internal-docs/research/mc-ui-live/`, outside
regenerable build output. No paid provider or operator config is used.
