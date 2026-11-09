# Thalamus Pi extension

TypeScript with no build step: Pi loads the `.ts` sources as they are, and
`npm run typecheck` checks them against Pi 1.5.0's own declarations. Every Pi head that the `thalamus-harness` module runs loads it: the module
starts each head headless as
`pi --mode rpc --session <session file> --no-extensions -e <dir>/index.ts -e <anthropic-auth>`,
with this folder staged for the module's build as
`<module data folder>/pi-extension-<first nine hex digits of the commit>/`. The
extension attaches the head's session to the module and, from then on, makes every model
request carry only what the module plans for it. A head attaches only from Pi 1.5.0, the
release the module starts every head from.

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
`pi --mode rpc --session <file> --no-extensions -e <this extension> -e <anthropic-auth>` and
holds Pi's RPC pipe. The module reads from Pi's own RPC events whether a turn runs
(`agent_start`, `agent_settled`, and `get_state` at attach), stops a turn (`clear_queue`,
then `abort`), and sets each run's model (`set_model`, `set_thinking_level`). This extension
carries everything about messages: deliveries of both kinds (plain prompts, and template sends
Pi stores as its own extension messages), each request's render from the compaction plan, the
plan's tools and system text, and the attach.

The module gives the Pi it starts a launch token in `THALAMUS_HEAD_LAUNCH`. Bootstrap takes it
once at load, removes it from the environment so Pi's tools don't inherit it, and names it in
the attach, which ties the session to that Pi's RPC pipe. A Pi without a token doesn't attach.
The attach reply must say `run_control: "rpc"`; from a module that doesn't, the extension
refuses to attach and asks Pi to shut down, since such a module would expect the extension to
report and stop turns itself. A stop clears Pi's queue first; the watch row then names the
deliveries it cleared (`cleared`), which Pi never stored, so the deliveries after them go out.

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

If any check fails, or the module can't be reached, the extension doesn't attach and logs
one warning naming the cause. The head's gates act only on sessions that attached, so for
that session the extension neither aborts Pi's turns nor stops a model request or tool call
for want of the module's plan. It doesn't stay that way: the module stops a Pi whose attach
it refused, or that hasn't attached 30 s after it started, so no head runs without the
module in control.

The check runs at `session_start`, not at extension load, so a standalone plugin loaded
after Thalamus is still visible to it. Pi 1.5.0's SDK awaits resource loading before
building the session
([sdk.js:78–81](https://unpkg.com/@earendil-works/pi-coding-agent@1.5.0/dist/core/sdk.js)),
and `AgentSession` builds its extension runner from the loaded set before `bindExtensions`
emits `session_start`
([agent-session.js:2678–2698,2981–3004](https://unpkg.com/@earendil-works/pi-coding-agent@1.5.0/dist/core/agent-session.js)).

### Attaching

A head the module starts runs under a holder (`crates/thalamus-harness-module/src/holder`),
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
durable key, and a cancel is kept and sent once the module answers again. A head marked
`$THALAMUS_MANAGED_HEAD` (its holder sets it) runs no agent and no tool while it isn't
attached: a run that starts while the attach is still settling waits for it, and is
stopped, with nothing sent to the model, if the attach doesn't come.

A Pi with no holder reads the discovery file `$THALAMUS_HEAD_DISCOVERY_FILE` instead,
falling back to
`<data home>/cortexkit/thalamus-harness/pi-heads.json` (`$XDG_DATA_HOME`, or
`~/.local/share`). The module publishes it atomically as
a regular file, mode **0600** owned by the current user on Unix, or with an owner-only
access-control list (DACL) on Windows:

```json
{"version":1,"origin":"http://127.0.0.1:12345","token":"opaque-per-boot-token"}
```

The token changes at every module start. Same-user processes can read the file, so the
token is not proof of a process's identity. Only numeric loopback origins are accepted;
redirects, oversized replies and waits over five seconds are refused.

`POST /pi/open` carries the token as a bearer, a protocol-4 envelope (`protocol_version`,
`request_id`, `session_id`) and `session_file`, `cwd`, `pi_version`, `launch` (the launch
token above), and `model` (Pi's provider, id and API, with its context window and output
limit; the module refuses an open without both). The module asks core for the head's plan,
admits the session, and answers `run_control` and its initial state:

- the session's window as the runner keeps it (built by `window_state` in
  `crates/thalamus-harness-module/src/runner/window.rs`): among others `lineage`, the
  session's current history line; `first_ordinal`, the number of the first entry the window
  holds; `acked`, the newest entry the module has stored, which the extension sends after;
  and `cut`, where an applied compaction view cuts history;
- `bounds`, the transport limits (`max_message_bytes`, `queue_bytes`, `queue_messages`,
  `chunk_bytes`), set in `crates/thalamus-harness-module/src/bridge/shim_v4.rs`;
- the frozen plan's `system_text` and `tools`, and the `surface_generation` they belong to;
- `session_token`, which every later route for this session requires instead of the boot
  token.

### After attaching

- **Entries.** The extension sends Pi's new session entries to the module, which stores
  their ids, numbers and digests; Pi stays the only writer of its journal.
- **Deliveries.** The extension watches the module for deliveries, claims each one
  (`/pi/push/claim`), gives it to Pi and reports where Pi stored it (`/pi/push/landed`).
- **Model requests.** Before a request, the `context` hook asks the module for the
  request's plan (`POST /pi/step`), which runs the session's compaction and answers the
  render plan. The request is rendered from Pi's own journal under that plan, and a
  failure aborts it. An answer with no plan and nothing to add leaves Pi's request as Pi
  built it. Every request asks, even after the module answered that it need not be asked
  on every request (`per_request: false`), so a request never goes to the model while
  the module is away; the answer doesn't change the request's bytes.
- **Tools.** The plan's tools are registered with `pi.registerTool` and made the active
  set, so Pi's built-in tools are off. A call runs in the module (`/pi/tools/execute`).
  Pi validates a call against a coerced copy of its arguments and gives the tool that
  copy (a `null` in a required string becomes `"null"`), so each plan tool's
  `prepareArguments` first checks the raw arguments against the tool's schema with
  coercion off (`head/arguments.ts`), using the pi-schema package the running Pi validates
  with. Valid arguments reach the module exactly as the model wrote them; invalid ones
  fail the call before it runs, with Pi's own wording of the failure, and so does every
  call when that package can't be loaded.
- **Compaction markers.** When the module asks for a marker, the extension writes it as
  Pi's own compaction entry at the next turn boundary. Pi's own compactions are refused.

## Files

| Path | Role |
|---|---|
| `index.ts` | Entry: head mode without launch variables, otherwise the module-launched path. |
| `head/` | Head mode: `bootstrap.ts` (checks and attach), `connect.ts` (discovery and `/pi/open`), `compose.ts` (wiring), `window.ts` (entries), `deliver.ts`, `step.ts`, `tools.ts` with `arguments.ts` (plan tools and their argument check), `marker.ts` and the rest of the head's parts. |
| `shim/` | The host-neutral transport, queue, event and digest code. |
| `vendor/compaction-view/` | The compaction view library built to WebAssembly, which stays JavaScript, with a declaration file beside its loader. |
| `launch.ts`, `lifecycle.ts`, `bridge.ts` | The module-launched path. |
| `transport.ts` | The loopback HTTP envelope and limits both paths use. |
| `host.ts` | The parts of Pi's extension interface the extension uses, from Pi's published declarations. |
| `wire.ts` | The JSON the module sends the extension and expects back, with the Rust type each shape mirrors. |
| `test/` | `node:test` suites against fake modules and fake Pi runners (head mode's run on Pi 1.5.0, the exact-pinned development dependency), and `live.py`, a local-only test of the module-launched path with a real Pi 1.3.0, the release that path was measured on, and a fake module. |

## Verification

From the repository root, with a Node that strips types by default (22.18 or newer;
the build server runs 24). The tests import Pi itself and the type check reads Pi's
declarations, exact-pinned development dependencies, so install them from the lockfile
first:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
npm run --prefix pi-extension/thalamus typecheck
node --test pi-extension/thalamus/test/*.test.ts
```
