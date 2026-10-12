# Thalamus OpenCode v1 bridge

Plain ESM, no install, generated files, package dependencies or user-side build.
OpenCode **1.18.35** loads `index.mjs` as a v1 function plugin. Only the entry
exports a plugin function: OpenCode invokes every function exported from that
file. Load its absolute `file://` URL in the private host's `plugin` config array.
The launcher supplies the module origin, session-scoped credential and measured
host version in the three `THALAMUS_*` variables documented in
[the protocol](../../docs/harness-bridge-protocol.md).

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
this skeleton. Magic Context must supply and validate that result when its lane
is built. Owner-supplied system-prompt and status-bar contributions remain deferred. Native AFT execution is an optional,
module-forwarded lane for scoped module-launched sessions; it is off by default.
The module must not admit policies requiring an absent lane. History contents
are not sent on the model-gate hot path.

**Loader errors are a separate boundary:** a plugin that never loads cannot
fence anything. The module/runner must refuse prompt dispatch until this
session's plugin admission is recorded. The tests here establish the loaded
plugin fence, not the future runner's outer admission check. Other OpenCode
versions and v2 session hooks are unverified.

## Verification

From the repository root, with Node 22 or newer (no package install):

```sh
node --version
node opencode-plugin/thalamus/check.mjs
node --test opencode-plugin/thalamus/test/unit.test.mjs opencode-plugin/thalamus/test/magic-context.test.mjs opencode-plugin/thalamus/test/native-tools.test.mjs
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
