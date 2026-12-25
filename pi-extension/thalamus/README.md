# Thalamus Pi extension

TypeScript with no build step: Pi loads the `.ts` sources as they are, and
`npm run typecheck` checks them against Pi 1.12.0's own declarations. Every Pi head that the `thalamus-harness` module runs loads it: the module
starts each head headless as
`pi --mode rpc --session <session file> --no-extensions -e <dir>/index.ts -e <sign-in package> ...`,
with this folder staged for the module's build as
`<module data folder>/pi-extension-<first nine hex digits of the commit>/`. A module
configured with a loader folder passes that folder's `index.ts` instead: the loader
(`loader/index.ts`) loads a version of this extension and switches versions only at a
run's start. The extension attaches the head's session to the module and, from then on,
makes every model request carry only what the module plans for it. Pi 1.12.0 is pinned
for hosted heads, with 1.11.0 for rollback. The extension still accepts Pi 1.10.0, 1.9.1, 1.9.0, 1.8.0, 1.7.0, 1.6.1 and 1.6.0.
The module takes sign-in packages from [`pi.plugins`](../../docs/module-surface.md#32-hosted-heads).

On Pi, as measured on Pi 1.3.0 (`test/live.py`), a handler that throws in `context` or
`before_provider_request` does **not** stop the provider request; only `ctx.abort()`
does. So every gate below turns every failure, its own exceptions included, into an
abort.

## Entry

`index.ts` chooses a path from the environment. With no module launch variables (no
`THALAMUS_BRIDGE_*`, `THALAMUS_PI_VERSION` or `THALAMUS_PI_LIFECYCLE_GENERATION`) it
registers head mode, which is how every head runs: the module refuses those variables in
a head's configured environment.

With launch variables present it takes the module-launched path instead (`launch.ts`,
`lifecycle.ts`, `bridge.ts`). There the extension reads the module's token from the
descriptor named by `THALAMUS_BRIDGE_TOKEN_FD` and removes every `THALAMUS_BRIDGE_*`
variable from the environment, admits the session with the module before any prompt, and
aborts any model request or tool call the module has not allowed for that step. A
malformed launch descriptor keeps that path, failing closed; it never falls back to head
mode. The module no longer starts Pi with launch variables.

### Who controls what

The module starts each head as
`pi --mode rpc --session <file> --no-extensions -e <this extension> -e <sign-in package> ...` and
holds Pi's RPC pipe. The module reads from Pi's own RPC events whether a turn runs
(`agent_start`, `agent_settled`, and `get_state` at attach), stops a turn (`clear_queue`,
then `abort`), sets each run's model (`set_model`, `set_thinking_level`), and gives Pi the
messages sent to the head. Pi alone writes its journal (the session file); the extension
tells the module when Pi wrote to it, and the module reads and indexes the new entries
itself. The extension renders each request from the compaction plan, installs the plan's
tools and system text, and attaches the session.

The module gives the Pi it starts a launch token in `THALAMUS_HEAD_LAUNCH`. Bootstrap takes it
once at load, removes it from the environment so Pi's tools don't inherit it, and names it in
the attach, which ties the session to that Pi's RPC pipe. A Pi without a token doesn't attach.
The attach reply must say `run_control: "rpc"`; from a module that doesn't, the extension
refuses to attach and asks Pi to shut down, since such a module would expect the extension to
report and stop turns itself.

## Head mode

At `session_start`, `head/bootstrap.ts` starts the attach and returns at once; the checks
and the open run in the background. Pi in RPC mode reads no command from its RPC pipe until
every `session_start` handler has returned
([rpc-mode.js:289,644](https://unpkg.com/@earendil-works/pi-coding-agent@1.5.0/dist/modes/rpc/rpc-mode.js)),
and the module answers a held head's open only once it has heard from Pi over that pipe,
so an attach awaited there would wait on itself. Until the attach settles, every run and
every message sent to Pi waits for it at its start (`before_agent_start`, `input`). Once
the open is answered, `head/compose.ts` sets the session up, once per attach: it loads
Pi's helpers, installs the plan's tools, which Pi offers from its next run on, and starts
the delivery window and the module's watch. Before it opens, the attach checks:

- that Pi has its launch token and a readable holder link (see Attaching);
- Pi's version, read from the executing CLI's npm package metadata, resolving launcher
  symlinks first. An unknown layout, such as a bundled executable without that metadata,
  is left unmanaged rather than guessed;
- Pi's effective settings: `compaction.enabled` must be `false` and `cacheWarming` must be
  `"off"`;
- that standalone Magic Context is absent: its `ctx_reduce`, `ctx_expand`, `ctx_search`,
  `ctx_memory` and `ctx_note` tools, any `/ctx-*` command, and Magic Context paths among
  loaded tools and commands or in the settings' `extensions` and `packages`, including
  configured plugins that are disabled or failed to load. That last part refuses some
  harmless setups on purpose: an unmanaged Pi is safer than two compactors on one session;
- that the session is persisted and has a working directory.

The check runs at `session_start`, not at extension load, so a standalone plugin loaded
after Thalamus is still visible to it. Pi 1.5.0's SDK awaits resource loading before
building the session
([sdk.js:78–81](https://unpkg.com/@earendil-works/pi-coding-agent@1.5.0/dist/core/sdk.js)),
and `AgentSession` builds its extension runner from the loaded set before `bindExtensions`
emits `session_start`
([agent-session.js:2678–2698,2981–3004](https://unpkg.com/@earendil-works/pi-coding-agent@1.5.0/dist/core/agent-session.js)).

If any check fails, or the module can't be reached, the extension doesn't attach and logs
one warning naming the cause. If the open was sent and then refused, or its answer never
came (past the outage bound under Attaching), the module may already hold the session as
attached, so the extension also asks Pi to shut down.

What an unattached Pi may still do depends on its holder's marker. Every Pi the module
starts runs under a holder that sets `$THALAMUS_MANAGED_HEAD`
(`MANAGED_HEAD_VARIABLE` in `crates/thalamus-holder/src/process.rs`), and
such a Pi runs nothing while unattached: `before_agent_start` waits for the attach to
settle and, if the session didn't attach, aborts the run before anything goes to the
model; the `context` hook refuses a model request with no attached session
(`thalamus_head_unattached`); and `tool_call` blocks every tool. A Pi without the marker
is left unmanaged: the gates act only on sessions that attached, so the extension neither
aborts its turns nor stops a model request or tool call for want of the module's plan.

The module separately ends a Pi that doesn't come under its control. It stops a listed
head it launched that hasn't attached 30 s after it started (`ATTACH_WITHIN` in
`crates/thalamus-harness-module/src/pi_hosted/supervise.rs`), and retires and stops an
on-demand head that hasn't opened and reported its installed tools 10 s after its launch
began (`SESSION_ATTACH_WITHIN` in `pi_hosted/on_demand.rs`, reason `startup_timeout`).
These timeouts end the process; nothing goes out before they expire, since a marked Pi
sends no model request and runs no tool while it waits. A listed head whose attach was
refused isn't stopped by the module: its extension asks Pi to shut down, and the module
asks Pi for its state now and then so that an idle Pi acts on that request. An on-demand
head whose open was refused is retired and stopped.

### Attaching

A head the module starts runs under a holder (`crates/thalamus-holder`),
which gives Pi the address of its plugin listener in `$THALAMUS_HOLDER_ENDPOINT` and its
bearer token on an inherited descriptor named by `$THALAMUS_HOLDER_TOKEN_FD`. The
extension reads the token once at load, before Pi can run a tool, and closes the
descriptor, so no process Pi starts can read it. Every request, the open included, goes
to that listener with that token, and the holder passes it to whichever module instance
is attached. The address and token stay the same for Pi's whole life, so a module
restart changes nothing here. A descriptor that is missing or holds no token leaves the
head unattached, by name (`holder_token_unavailable`); it never looks for the module
anywhere else.

While the module is away (a refused connection, a timeout, a 5xx, or the holder's
`503 recovering`), each request is sent again, the same bytes with the same request id,
until the module answers or five minutes have passed since the first failure; past that
it fails `thalamus_unavailable`. A tool call is sent again only when it carries its
durable key, and a cancel is kept and sent once the module answers again. A holder-marked
head whose attach waits out such an outage meanwhile starts no run and calls no tool
(see Head mode).

A Pi with no holder link remains unattached. There is no discovery file or fallback
connection. Step recording is separately opt-in: `THALAMUS_PI_RECORD_SWITCH_DIR` names
the folder holding `thalamus-step-records.json`; recording stays off when it is unset.

`POST /pi/open` goes, like every request, to the holder's listener with the holder's
token as a bearer. It carries a protocol-4 envelope (`protocol_version`, `request_id`,
`session_id`) and `session_file`, `cwd`, `pi_version`, `launch` (the launch token above),
`model` (Pi's provider, id and API, with its context window and output limit; the module
refuses an open without both) and `forks: 1`, with `outbox: 1` when the extension keeps a
report queue and `tool_order` when it has installed tools to report. The holder checks its
token and passes the request to the module instance attached to it; the module never sees
that token. The module takes the open only from the Pi it started with that launch token.

Where the plan comes from depends on how the module started the head. For a head listed
in the module's configuration, the module asks core for the head's plan at the open and
admits the session. An on-demand head's plan was admitted when the module launched it:
its open uses that admitted plan (or, once the session is committed, the tools and system
text in effect for it) and never asks core. The answer carries `run_control` and the
session's initial state:

- the session's window as the runner keeps it (built by `window_state` in
  `crates/thalamus-harness-module/src/runner/window.rs`): among others `lineage`, the
  session's current history line; `first_ordinal`, the number of the first entry the window
  holds; `acked`, the newest of Pi's entries the module has read from the journal and
  indexed (its id, number, last part and digest), or `null`; and `cut`, where an applied
  compaction view cuts history;
- `bounds`, the transport limits (`max_message_bytes`, `queue_bytes`, `queue_messages`,
  `chunk_bytes`), set in `crates/thalamus-harness-module/src/bridge/shim_v4.rs`;
- the frozen plan's `system_text` and `tools`, and the `surface_generation` they belong to;
- `store_epoch`, which the extension keeps with each report it queues;
- `session_token`, which does not replace the holder's token. Every later request still
  carries the holder's bearer, and the extension adds the session's `session_id` to each
  route; the module serves a route only for a session bound to the Pi behind that holder
  (`exchange_held_inner` in `crates/thalamus-harness-module/src/pi_head/open.rs`). An
  on-demand open also answers `watch_session_token: true`. The extension then adds
  `session_token` to the watch requests that report its installed tool order, which is how
  the module records that order during an on-demand attach, before the session is
  committed. A listed head's open doesn't advertise it, and the extension sends the token
  nowhere.

### After attaching

- **Entries.** Pi alone writes its journal. When a turn ends, the extension sends
  `POST /pi/wrote`, a notice that names no entry; the module reads the entries Pi appended
  after the last one it indexed from the session file itself, and stores their ids,
  numbers and digests (`crates/thalamus-harness-module/src/pi_head/open/intake.rs`). The
  module also reads the journal after an attach, when Pi's run state changes, before it
  answers a step, and after a request that went out without asking.
- **Model requests.** Before a request, the `context` hook either asks the module or joins
  the request locally. Asking is `POST /pi/step`: the module runs the session's
  compaction and answers the render plan, the request is rendered from Pi's own journal
  under that plan, and a failure aborts it. An answer with no plan and nothing to add
  leaves Pi's request as Pi built it. Each answer also says what the extension can check
  by itself until the next one (`asks`). A request with nothing to ask for (for instance,
  one that follows a tool result and appends to the request the extension holds, with
  nothing waiting that only a step's answer delivers) goes out without asking when the
  last answer said to act on that: the extension joins it from the held request and the
  entries Pi appended since, sends it without calling the module, even while the module
  is away, and reports it afterwards (`/pi/step/rendered` with `asked.unasked_at_ms`),
  after which the module reads the new entries (`head/asks.ts`, `head/step.ts`).
  `per_request: false` is a different answer and no reason to skip a step: it says the
  session has no compaction plan, no messages the module delivered with a tool result to
  place on the request, and no senders who could send one, so asking changes no byte of
  the request. A request that has to ask still asks, and waits for the module while it is
  away.
- **Tools.** The plan's tools are registered with `pi.registerTool` and made the active
  set, so Pi's built-in tools are off. A call runs in the module (`/pi/tools/execute`).
  Pi validates a call against a coerced copy of its arguments and gives the tool that
  copy (a `null` in a required string becomes `"null"`), so each plan tool's
  `prepareArguments` first checks the raw arguments against the tool's schema with
  coercion off (`head/arguments.ts`), using the pi-schema package the running Pi validates
  with. Valid arguments reach the module exactly as the model wrote them; invalid ones
  fail the call before it runs, with Pi's own wording of the failure, and so does every
  call when that package can't be loaded.
- **New models.** `head/models.ts` has Pi ask pi.dev for its providers' model lists once
  claustrum-auth has said that its models are complete, or five seconds after the attach if it
  says nothing, and then every 30 minutes. Pi sends a request for a provider at most every
  four hours. When Pi offers other models afterwards, the extension tells the module with a
  notice on Pi's RPC pipe. A Pi that the module starts only for its model list looks once as
  its session starts (`catalog.ts`). The module starts every Pi with `--offline`, so that
  Pi itself looks for nothing, and lets the extension look with `THALAMUS_PI_MODEL_LISTS`. A
  `PI_OFFLINE` in the deployment's variables turns all of this off.
  What the module does with it is in
  [`docs/module-surface.md`](../../docs/module-surface.md#new-models).
- **Compaction markers.** When the module asks for a marker, the extension writes it as
  Pi's own compaction entry at the next turn boundary. Pi's own compactions are refused.

## Files

| Path | Role |
|---|---|
| `index.ts` | Entry: head mode without launch variables, otherwise the module-launched path. |
| `head/` | Head mode: `bootstrap.ts` (checks and attach), `connect.ts` (the holder connection, `/pi/open` and the module's routes), `compose.ts` (wiring and the unattached fence), `window.ts` (the request gate and the turn-end write notice), `step.ts` with `asks.ts` (asked and locally joined requests), `tools.ts` with `arguments.ts` (plan tools and their argument check), `marker.ts`, `models.ts` (new models from pi.dev) and the rest of the head's parts. |
| `catalog.ts` | The entry of a Pi that is started only for its model list: vault access and one look for new models. |
| `loader/` | The fixed extension a hosted Pi loads when the module is configured with a loader: it loads a version of this extension and switches versions at a run's start. |
| `shim/` | The host-neutral transport, queue, event and digest code. |
| `vendor/compaction-view/` | The compaction view library built to WebAssembly, which stays JavaScript, with a declaration file beside its loader. |
| `launch.ts`, `lifecycle.ts`, `bridge.ts` | The module-launched path. |
| `transport.ts` | The loopback HTTP envelope and limits both paths use. |
| `host.ts` | The parts of Pi's extension interface the extension uses, from Pi's published declarations. |
| `wire.ts` | The JSON the module sends the extension and expects back, with the Rust type each shape mirrors. |
| `test/` | `node:test` suites against fake modules and fake Pi runners (head mode runs on the pinned Pi 1.12.0 development dependency), and `live.py`, a local-only test of the module-launched path with a real Pi 1.3.0 and a fake module. |

## Verification

From the repository root, use Node 24 (as CI does) or Node 22.19 or newer in the 22.x
series. Pi 1.12.0 requires at least 22.19, and both series run TypeScript directly by
removing type annotations. The tests import Pi itself and the type check reads Pi's
declarations, so install the exact versions from the lockfile first:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
npm run --prefix pi-extension/thalamus typecheck
node --test pi-extension/thalamus/test/*.test.ts
```
