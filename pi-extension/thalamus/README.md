# Thalamus Pi bridge extension

Plain ESM with no install, build or package dependency. Pi **1.1.0** loads `index.mjs` as an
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
- a per-step model-send fence in `context` and a dispatch fence in `before_provider_request` that
  aborts unless this step's `context` pass recorded a module allow;
- a per-call initiation gate in `tool_call` that blocks on any failure;
- best-effort observations (`session_start`, `message_end`, `turn_end`, `agent_settled`,
  `tool_result`, `session_shutdown`) in one bounded queue with explicit loss reporting;
- the `/thalamus-notice <delivery id>` command, which fetches the notice bytes from the module and
  adds them with `pi.sendMessage`;
- `session_before_compact` cancel, only when the launch says Magic Context owns history;
- seams for the Magic Context adapter and the native-tool lane (AFT's tools registered with
  `pi.registerTool`), both left off by `index.mjs` until those lanes are built and confirmed by
  their owners.

## Files

| File | Role |
|---|---|
| `index.mjs` | Pi entry: takes launch settings, builds the bridge, registers it. |
| `launch.mjs` | Token descriptor read and environment scrub. |
| `bridge.mjs` | Admission, fences, tool gate, observe queue, notice command, compaction veto, seams. |
| `transport.mjs` | v2 envelope over loopback HTTP; a copy of the OpenCode plugin's, kept identical in its rules. |
| `check.mjs` | Syntax check of every file. |
| `test/unit.test.mjs` | `node:test` suite against a fake module and a fake Pi runner with Pi's measured fail-open semantics. |
| `test/live.py` | Local-only test with real Pi 1.1.0, the probes' mock provider and a fake module. |
| `test/fixtures/sabotage.mjs` | Test-only extension the live test loads first to make the bridge's own code throw. |

## Verification

From the repository root, with Node 22 or newer (no package install):

```sh
node --version
node pi-extension/thalamus/check.mjs
node --test pi-extension/thalamus/test/unit.test.mjs
```

The live test is **local-only**. It needs Python 3.9+, `node` on PATH, and the Pi 1.1.0 release
executable named by `THALAMUS_PI_BIN`:

```sh
THALAMUS_PI_BIN=~/.pi/agent/install/releases/1.1.0/node_modules/.bin/pi \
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
