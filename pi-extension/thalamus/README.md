# Thalamus Pi extension

Plain ESM with no build step. Every Pi head that `thalamus-pi` runs loads it: the module
starts each head headless as
`pi --mode rpc --session <session file> --no-extensions -e <dir>/index.mjs -e <anthropic-auth>`,
with this folder staged for the module's build as
`<thalamus-pi data folder>/pi-extension-<first nine hex digits of the commit>/`. The
extension attaches the head's session to the module and, from then on, makes every model
request carry only what the module plans for it. A head attaches only from Pi 1.3.0,
1.4.0 or 1.5.0.

On Pi, as measured on Pi 1.3.0 (`test/live.py`), a handler that throws in `context` or
`before_provider_request` does **not** stop the provider request; only `ctx.abort()`
does. So every gate below turns every failure, its own exceptions included, into an
abort.

## Entry

`index.mjs` chooses a path from the environment. With no module launch variables (no
`THALAMUS_BRIDGE_*`, `THALAMUS_PI_VERSION` or `THALAMUS_PI_LIFECYCLE_GENERATION`) it
registers head mode, which is how every head runs: `thalamus-pi` refuses those variables in
a head's configured environment.

With launch variables present it takes the module-launched path instead (`launch.mjs`,
`lifecycle.mjs`, `bridge.mjs`). There the extension reads the module's token from the
descriptor named by `THALAMUS_BRIDGE_TOKEN_FD` and removes every `THALAMUS_BRIDGE_*`
variable from the environment, admits the session with the module before any prompt, and
aborts any model request or tool call the module has not allowed for that step. A
malformed launch descriptor keeps that path, failing closed; it never falls back to head
mode. The module no longer starts Pi with launch variables.

## Head mode

At `session_start`, `head/bootstrap.mjs` checks before it attaches:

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

If any check fails, or the module can't be reached, Pi stays unmanaged with one warning
naming the cause. The head's gates act only on sessions that attached, so for that
session the extension neither aborts Pi's turns nor stops a model request or tool call
for want of the module's plan.

The check runs at `session_start`, not at extension load, so a standalone plugin loaded
after Thalamus is still visible to it. In the releases this was measured on, Pi's SDK
awaits resource loading before building the session
([sdk.js:78–81](https://unpkg.com/@earendil-works/pi-coding-agent@1.3.0/dist/core/sdk.js)),
and `AgentSession` builds its extension runner from the loaded set before `bindExtensions`
emits `session_start`
([1.3.0:2650–2653,2948–2959](https://unpkg.com/@earendil-works/pi-coding-agent@1.3.0/dist/core/agent-session.js),
[1.4.0:2679–2682,2977–2988](https://unpkg.com/@earendil-works/pi-coding-agent@1.4.0/dist/core/agent-session.js)).

### Attaching

`head/connect.mjs` reads the discovery file `$THALAMUS_HEAD_DISCOVERY_FILE`, or
`$XDG_RUNTIME_DIR/thalamus-pi-heads.json`, falling back to
`~/.local/share/cortexkit/thalamus-pi-heads.json`. The module publishes it atomically as
a regular file, mode **0600** owned by the current user on Unix, or with an owner-only
access-control list (DACL) on Windows:

```json
{"version":1,"origin":"http://127.0.0.1:12345","token":"opaque-per-boot-token"}
```

The token changes at every module start. Same-user processes can read the file, so the
token is not proof of a process's identity. Only numeric loopback origins are accepted;
redirects, oversized replies and waits over five seconds are refused.

`POST /pi/open` carries the token as a bearer, a protocol-4 envelope (`protocol_version`,
`request_id`, `session_id`) and `session_file`, `cwd`, `pi_version`, `model` (Pi's
provider, id and API, with its context window and output limit; the module refuses an
open without both) and Pi's loop state. The module asks core for the head's plan, admits the session, and
answers its initial state:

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
  built it, and once the module answers that it need not be asked on every request
  (`per_request: false`), the extension stops asking for that session.
- **Tools.** The plan's tools are registered with `pi.registerTool` and made the active
  set, so Pi's built-in tools are off. A call runs in the module (`/pi/tools/execute`).
- **Compaction markers.** When the module asks for a marker, the extension writes it as
  Pi's own compaction entry at the next turn boundary. Pi's own compactions are refused.

## Files

| Path | Role |
|---|---|
| `index.mjs` | Entry: head mode without launch variables, otherwise the module-launched path. |
| `head/` | Head mode: `bootstrap.mjs` (checks and attach), `connect.mjs` (discovery and `/pi/open`), `compose.mjs` (wiring), `window.mjs` (entries), `deliver.mjs`, `step.mjs`, `tools.mjs`, `marker.mjs` and the rest of the head's parts. |
| `shim/` | A copy of `host-shim/neutral/`, kept identical by `scripts/sync-pi-shim.mjs`. |
| `vendor/compaction-view/` | The compaction view library built to WebAssembly. |
| `launch.mjs`, `lifecycle.mjs`, `bridge.mjs` | The module-launched path. |
| `transport.mjs` | The loopback HTTP envelope and limits both paths use. |
| `check.mjs` | Syntax check of a fixed list of the extension's files. |
| `test/` | `node:test` suites against fake modules and fake Pi runners, and `live.py`, a local-only test of the module-launched path with a real Pi 1.3.0 and a fake module. |

## Verification

From the repository root, with Node 22 or newer. The tests import Pi itself, an
exact-pinned development dependency, so install it from the lockfile first:

```sh
node pi-extension/thalamus/check.mjs
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
node --test pi-extension/thalamus/test/*.test.mjs pi-extension/thalamus/shim/*.test.mjs host-shim/neutral/*.test.mjs
```
