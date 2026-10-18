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
this skeleton. Magic Context must supply and validate that result when its lane
is built. Owner-supplied system-prompt and status-bar contributions remain deferred. Native AFT execution is an optional,
module-forwarded lane for scoped module-launched sessions; it is off by default.
The module must not admit policies requiring an absent lane. History contents
are not sent on the model-gate hot path.

**Loader errors are a separate boundary:** a plugin that never loads cannot
fence anything. The module/runner must refuse prompt dispatch until this
session's plugin admission is recorded. The tests here establish the loaded
plugin fence, not the future runner's outer admission check. Other OpenCode
1.x versions are unverified; OpenCode 2.0.26 uses the separate entry below.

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
- `session.hook("compaction")`: refuses while Magic Context owns history
  (`THALAMUS_MAGIC_CONTEXT_HOST_RUNNER` set at launch), so the host never
  summarises behind Magic Context; otherwise it leaves compaction to the host.
  The Magic Context lane itself is off on OpenCode 2: a `prepare` admission
  reply is refused until Magic Context has an OpenCode 2 adapter.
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
{"route":"/bridge/v2/admit","plugin_version":"0.1.0","opencode_version":"2.0.26","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["session.prompt","tool.execute.after"],"history_transform":false,"magic_context":false,"native_tools":false}}
{"route":"/bridge/v2/observe","hook":"session.prompt","payload":{"sessionID":"ses_v2","messageID":"msg_user","prompt":{"text":"Fix the failing test"},"delivery":"steer"}}
{"route":"/bridge/v2/hook","hook":"session.context","payload":{"message_ids":["msg_user","msg_assistant"],"message_count":3}}
{"route":"/bridge/v2/hook","hook":"tool.execute.before","payload":{"tool":"shell","call_id":"call_v2","args":{"command":"npm test"}}}
{"route":"/bridge/v2/observe","hook":"tool.execute.after","payload":{"tool":"shell","sessionID":"ses_v2","agent":"build","messageID":"msg_assistant","id":"call_v2","input":{"command":"npm test"},"status":"completed","result":{"content":[{"type":"text","text":"ok"}]}}}
```

`native_tools` is `true` when the native catalog was registered. Not covered
here: OpenCode 2's `title` and `generate` model requests have their own hooks,
which this bridge does not register, and a compaction that Magic Context does
not own is left to the host without a module check.

## User-OpenCode entry (OpenCode 1.18.35)

`user.mjs` runs this bridge inside an OpenCode server you started yourself,
next to Magic Context's own plugin. List its `file://` URL in your OpenCode
config's `plugin` array **before** Magic Context's plugin. It never reads the
launch token pipe. Only sessions the Thalamus harness module has enrolled are
bridged; for every other session each hook returns at once, leaves input and
output unchanged and sends nothing.

- **Files.** `user-bridge/endpoint.json` and `user-bridge/enrolled.json` in the
  module's data dir (`THALAMUS_HARNESS_DATA_DIR`, else
  `${XDG_DATA_HOME:-~/.local/share}/cortexkit/thalamus-harness`). They are read
  synchronously and cached by mtime, size and inode. A folder that is not 0700,
  or a file that is not 0600, is refused and reported by path.
- **Marker.** An enrolled session is recorded in
  `globalThis[Symbol.for("cortexkit.bridged-sessions")]` (a `Map` of session ID
  to `{product:"thalamus", version}`) synchronously at the top of the hook, so
  Magic Context's plugin sees it and stands down. OpenCode 1.18.35 runs each
  plugin's hook in config order and awaits it (`plugin/index.ts:284-297`); it
  calls `event` hooks in order without awaiting them (`:255-262`). A value
  there that is not a `Map` refuses the session's step.
- **Historian children.** Each hidden historian child session this plugin
  creates is marked as `{product:"thalamus", version, role:"historian-child"}`
  right after creation, before its first prompt, so Magic Context's plugin
  stands down for it too. Children keep the bridge's existing child handling
  and are never admitted as user sessions. If the marker cannot be set, the
  run is abandoned and the child is retired unprompted.
- **Sticky.** Once marked, a session stays bridged until OpenCode exits, even
  if it is removed from `enrolled.json`, so it never moves back to Magic
  Context's plugin mid-life.
- **Requests.** `USER_MODE_REQUESTS` in `user-bridge.mjs` lists them: admission
  (`/bridge/v2/user/admit`, with the endpoint secret), then, with the session
  token in the launch token's place, `magic-context/ready`, the MC relay and
  cancel, and historian check-ins. No `/bridge/v2/hook` or `/bridge/v2/observe`.
  `module_instance` identifies one run of the module; a new value means the
  module restarted and no longer knows the session's token, so the session is
  admitted again once.
- **Failing closed.** For a bridged session, a missing or refused endpoint
  file, an unreachable module, a `not_enrolled` answer, a relay failure or a
  Magic Context failure refuses the step with `THALAMUS_MODEL_SEND_REFUSED:
  <reason>`.
- Not in this mode: native AFT tools, MC UI screens and the dreamer. The
  historian runs, so bridged sessions can compact.

Live check (private host, never port 9999): `python3 probes/opencode/user_bridge_live.py`.

## Verification

From the repository root, with Node 22 or newer (no package install):

```sh
node --version
node opencode-plugin/thalamus/check.mjs
node --test opencode-plugin/thalamus/test/unit.test.mjs opencode-plugin/thalamus/test/magic-context.test.mjs opencode-plugin/thalamus/test/native-tools.test.mjs \
  opencode-plugin/thalamus/test/bridge-v2.test.mjs opencode-plugin/thalamus/test/native-tools-v2.test.mjs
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
copies this directory as the plugin. Four tests: the bridge is `active` in
`/api/plugin` and an admitted turn reaches the model once; an unreachable module
fails the execution with `THALAMUS_MODEL_SEND_REFUSED` and zero model requests;
a denied `shell` call returns `THALAMUS_TOOL_REFUSED` and its command does not
run; with Magic Context owning history a manual compaction fails with the
refusal and makes no model request. 2.0.26 lists configured plugins shortly
after `/api/info` answers, so the test waits for `active` before any turn.

## Magic Context: module-owned relay (OpenCode 1 only)

Both switches default off. Enabling the OpenCode 1 MC lane now requires
`magic_context.enabled: true` **and** `mc_relay.enabled: true`; an active MC lane
without the relay fails configuration validation with `mc_lane_requires_relay`
before reading the plugin or launching a host. OpenCode 2 and Pi do not select
this MC lane. Once admitted, the OpenCode 1 plugin always injects the module's
relay. There is no direct MC connection mode or refusal fallback in this lane.
`connectionFile` is still passed because MC's public constructor requires it;
the injected branch does not read it. MC's own non-injected callers outside
this plugin are unchanged.

`mc-relay.mjs` sends each already encoded frame (including each `reply.page`)
once, with the existing per-launch bridge credential. `deadlineMs` from MC is
already an absolute Unix-ms timestamp. Abort sends a separate cancel using the
original request UUID. Relay JSON rejects as `{source:"relay",code}`; an MC Error
frame rejects as `{source:"module",...originalError}` so MC retains its existing
module-error policy. Neither case can trigger a direct connection. Answer bytes
are returned unchanged and MC assembles pages. To prevent reusing a route bound
to another project, the
`x-thalamus-project-root` header must name the module session's admitted root
(the same spelling, or another absolute spelling of the same directory) before
the module opens or reuses any route. MC payloads remain opaque.

### Adapter-owned relay-v1 obligations

Magic Context (MC) publishes `relay-v1.json`, a set of recorded relay exchanges
with expected outcomes. The module's tests replay them through its transport, which
proves the relay forwards bytes, errors, deadlines and cancellation correctly. The
remaining expectations concern the record MC's adapter keeps of each step, and that
record is kept by MC's public adapter, which this plugin loads rather than
reimplements. The MC tests below, under
`packages/plugin/src/hooks/magic-context/host-runner/` at MC commit
`f76234b8b362d3f1ee10850f754020ab991d62e9`,
cover those expectations:

| Obligation | MC source test |
| --- | --- |
| Applied-once frozen bytes, exact retry and restart | `outcome-process.test.ts`: `OpenCode v1 SIGKILL between steps replays durable per-subject ops and unavailable identically`; `record.test.ts`: `module-ahead descent drops speculative hook answers and retries the same ordinals` |
| Hydrate saved operation versions, not the latest | `record.test.ts`: `restart replays pinned op versions; unknown version declares a prefix event` |
| Whole-message raw freeze and all sibling/part subjects burned | `record.test.ts`: `A9 partial failure freezes raw, burns every part subject and resends one message`; `record-review.test.ts`: `partial failure and restart retain raw bytes, even after a durable status resend` |
| Independent served and ingested cursors, exact ingest and receipts | `provider-client.test.ts`: `hooks carry committed high-water, burn list, part identity and final pass barrier with verbatim ingest`; `ordinary status sends only un-ingested content and never advances a durable cursor by itself`; `bootstrap continuation wait sends the next encoded page immediately, after durable acknowledgement` |
| Structural/late/superseded replacement refusal; preserved coverage and last-not-applied | `record.test.ts`: `checks run in contract order and only applied coverage may move a marker`; `provider-client-review.test.ts`: `mismatched, superseded and duplicate step answers cannot apply a view` |
| Accepted replacement plus frozen tail; coverage retains raw end-message ID and ordinal, not only a watermark | `record.test.ts`: `structural validator sees replacement plus frozen served tail, not live host bytes`; `opencode-adapter.test.ts`: `marker rows have no ordinal, hook or status slot; markers move only on applied views` |
| Carrying-request receipt stays pending until a terminal clean HTTP 200 (`receipt-*` cases); this plugin never reports one, so OpenCode 1 receipts stay pending | `bridge-marker.test.ts`: `only terminal 200 clean stream advances served watermark including refusal stops`; `bridge-adapter.test.ts`: `applied bridge receipt round-trips and acknowledges only a clean carrying response` |
| Pi branch/entry aliases | Not applicable: this is the OpenCode 1 lane; Pi alias projection remains in MC's Pi adapter. |

These tests live in MC's repository; this repository does not replay every
adapter snapshot in `relay-v1.json` itself. Plugin tests independently
assert opaque bytes, cancel correlation, absolute deadlines, error provenance,
no retries, no direct transport, and commit/frozen-view publication fences.

The released receipt/host-fact shapes, native marker admission and the OpenCode 1
request material are documented in
[`docs/harness-bridge-protocol.md`](../../docs/harness-bridge-protocol.md).
**Native markers advance only with complete material:** the plugin sends MC the
request's final system strings, the exact definitions of AFT native tools, and
in `unobserved_tools` the exact names of every other carried tool. It omits the
material when the system strings or the complete tool-name set cannot be known.
MC at the current pin bounds the unobserved tools from provider usage: a native
marker for a request that names any of them advances only after an earlier
successful request with the same model, the same system strings and the same
tool names (visible and unobserved) has reported its usage. So
`MC_CONSUMES_UNOBSERVED_TOOLS` in `mc-marker.mjs` is `true`, and requests that
carry OpenCode's built-in tools send their material with those tools named in
`unobserved_tools`. The live probe below
checks host facts and the material, not a crossing-fold cut.

**Every MC conversation system is managed or refused.** Stock 1.18.35 calls the
messages hook before the system hook; the operator's examined private build
(also labelled 1.18.35) calls system before messages. The bridge handles both
without learning an order from previous requests. It manages the exact retained
system array after MC publishes the current history: directly in stock's system
hook, or in the private build's following messages hook. Both hosts copy system
strings before `chat.params`, so params is an independent refusal barrier, not a
place to rewrite them. Missing, changed or ambiguously paired system material
refuses the conversation rather than falling back to raw strings.

The pinned stock title-agent base prompt is recognized by its complete content,
including when a user-system suffix follows it. Stock titles stay raw and their
params calls never consume the conversation's state. When a customised title
reaches the system hook after Magic Context's adapter returns the message view
for the current conversation step, not a previous request, the bridge asks
Magic Context for system guidance and replaces the title request's system
strings in place.
**One permitted unmanaged side-request case remains:** a customised title can
reach its system hook before the adapter returns that step's view, then bypass
the messages hook. Its system may remain unchanged because this is a title
side request, not a request carrying the conversation history.
If that same ambiguous system is actually a conversation, the deferred messages
hook manages it or the params barrier refuses it. If two system arrays could
belong to the same conversation request, the bridge refuses rather than guessing
which array the provider will use. Native
compaction is still refused before its model request while MC owns history.

### Local real-module proof

The registered ignored test is
`opencode::tests::real_opencode_magic_context_lane`. Its previous fake HTTP
bridge/direct-MC live flow was removed because it cannot satisfy MC's strict
host-lane admission. The replacement uses a supervised real harness module,
real MC, real OpenCode 1.18.35, and a supervised fake prefrontal-core. The fake
core publishes the session scope that real Prefrontal would: a scope it owns and
has authorized, listing the harness module as allowed to carry calls to MC. MC
refuses the relay without it.
Only the model is fake. No paid provider or operator state is used.

Build Magic Context (MC) 0.49.11 at `f76234b8b362d3f1ee10850f754020ab991d62e9`
in a private clone of the read-only `CortexKit-scratch/pins/magic-context-f76234b8`
checkout named in the commands below. The Mac needs `ckdev-mc` from that build, not an earlier staged binary.
The fixture must be at **context migration 102** (MC's
`packages/plugin/src/features/magic-context/storage-db.ts`,
`LATEST_SUPPORTED_VERSION`). The MC-supplied v102 fixture with digest
`fedd8cbe8ed1efc6eab01bfe18bd2b2eca7a7ea0558cddb6a37a3643f951b804` remains
usable. MC's pinned `docs/integrations/host-runner.md` describes copying a fixture
into scratch, but its example still names the older schema-100 fixture; that
example is not compatible with this bridge's exact-version check. Never use a
live store or let this plugin migrate one.

These are **Mac commands**, not part of the Linux gate:

```sh
MC_STAGE="$(mktemp -d)" && chmod 700 "$MC_STAGE"
MC_ROOT="$MC_STAGE/magic-context"
git clone --quiet /Users/sampleuser/Work/Projects/CortexKit-scratch/pins/magic-context-f76234b8 "$MC_ROOT"
git -C "$MC_ROOT" checkout --quiet --detach f76234b8b362d3f1ee10850f754020ab991d62e9
test "$(git -C "$MC_ROOT" rev-parse HEAD)" = f76234b8b362d3f1ee10850f754020ab991d62e9
# Capture Cargo's executable path, independent of its configured target directory.
MC_BUILT="$(cd "$MC_ROOT" && RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER= cargo build --release --locked -p mc-module --bin ck-mc --message-format=json | python3 -c 'import sys,json; print(next(m["executable"] for m in map(json.loads,sys.stdin) if m.get("reason")=="compiler-artifact" and m.get("executable") and m["target"]["name"]=="ck-mc"))')"
(cd "$MC_ROOT" && bun install --frozen-lockfile && bun run --cwd packages/plugin build)
# MC's staging helper copies and signs the executable under a development name.
MC_DEV="$(cd "$MC_ROOT" && bun packages/e2e-tests/scripts/stage-executable.ts "$MC_BUILT" ckdev-mc.f76234b8 ck-mc)"
cp "$MC_DEV" "$MC_STAGE/ckdev-mc"
cp <MC-supplied-context-v102.db> "$MC_STAGE/context-v102.db"
"$MC_STAGE/ckdev-mc" --version  # must report 0.49.11 and f76234b8
(cd "$MC_STAGE" && shasum -a 256 ckdev-mc context-v102.db > SHA256SUMS && cat SHA256SUMS)
# The probe seeds memory with MC's own identity and hash helpers. The normal
# plugin build does not produce these fixture-only exports.
(cd "$MC_ROOT/packages/plugin" &&
  bun build src/features/magic-context/memory/project-identity.ts --outfile dist/fixture-helpers/project-identity.js --target node &&
  bun build src/features/magic-context/memory/normalize-hash.ts --outfile dist/fixture-helpers/normalize-hash.js --target node)
```

Record the copied `$MC_STAGE/ckdev-mc` binary's SHA-256 from the `shasum` staging
command above and supply it as
`THALAMUS_MC_SHA256`; no binary digest from an earlier pin is valid. The probe
never computes its own expected checksums. The fixture digest above is the
default; `THALAMUS_MC_CONTEXT_FIXTURE_SHA256` overrides it only for another
MC-supplied v102 fixture with an independently recorded digest. The probe copies
the fixture to private scratch and verifies migration 102 before MC starts.

Build the daemon from the pin into **this worktree's** build directory, and build
the module and scope-owner fixture. Capture Cargo's actual paths rather than
assuming its configured target directory:

```sh
export THALAMUS_SUBCONSCIOUS_ROOT=<subconscious checkout at the pinned test-daemon commit>
export THALAMUS_MC_HOST_RUNNER="$MC_ROOT/packages/plugin/dist/host-runner.js"
export THALAMUS_MC_BIN="$MC_STAGE/ckdev-mc"
export THALAMUS_MC_SHA256=<independently-recorded-f76234b8-staging-digest>
export THALAMUS_MC_CONTEXT_FIXTURE="$MC_STAGE/context-v102.db"
# The probe requires both digests in SHA256SUMS beside the fixture; write it
# again here so it matches the staged files the test is about to check.
(cd "$MC_STAGE" && shasum -a 256 ckdev-mc context-v102.db > SHA256SUMS && cat SHA256SUMS)
export THALAMUS_OPENCODE_BIN=<OpenCode 1.18.35 executable>
export RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER=
export THALAMUS_SUBC_BIN="$(CARGO_TARGET_DIR="$PWD/target/local-subc" cargo build --locked --manifest-path "$THALAMUS_SUBCONSCIOUS_ROOT/Cargo.toml" --bin ck-subc --message-format=json | python3 -c 'import sys,json; print(next(m["executable"] for m in map(json.loads,sys.stdin) if m.get("reason")=="compiler-artifact" and m.get("executable") and m["target"]["name"]=="ck-subc"))')"
eval "$(cargo build --locked -p thalamus-harness-module --bins --message-format=json | python3 -c 'import sys,json,shlex; names={"ck-thalamus-harness":"THALAMUS_HARNESS_BIN","harness-native-fixture":"THALAMUS_SCOPE_FIXTURE_BIN"}; [print("export "+names[m["target"]["name"]]+"="+shlex.quote(m["executable"])) for m in map(json.loads,sys.stdin) if m.get("reason")=="compiler-artifact" and m.get("executable") and m["target"]["name"] in names]')"
cargo test --locked -p thalamus-harness-module --lib opencode::tests::real_opencode_magic_context_lane -- --ignored --exact --nocapture
```

The Rust test checks both staged input checksums before staging **all launched
binaries** with `ckdev_binary`. The probe copies the fixture into private scratch
before opening it. `THALAMUS_MC_RELAY_EVIDENCE` optionally overrides the evidence
directory (default `.cortexkit/internal-docs/research/mc-relay-live`, uncommitted).
It saves only test provider/relay records, never launch credentials.

To exercise both host builds on a Mac, keep the other staged environment inputs
from the recipe above and run these commands from this checkout. First, the
operator's private executable (the test stages a development-named copy):

```sh
THALAMUS_OPENCODE_BIN="$HOME/.opencode/bin/opencode" \
THALAMUS_MC_RELAY_EVIDENCE="$PWD/.cortexkit/internal-docs/research/mc-opencode" \
RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER= \
cargo test --locked -p thalamus-harness-module --lib \
  opencode::tests::real_opencode_magic_context_lane -- --ignored --exact --nocapture
```

Install the stock release into a private scratch folder, not the operator's
installation. The official release archive contains the standalone `opencode`
binary; no installer, global package manager or OpenCode configuration is used:

```sh
STOCK_OC1="$(mktemp -d "${TMPDIR:-/tmp}/opencode-stock-1.18.35.XXXXXX")"
case "$(uname -m)" in
  arm64) OC_ARCH=arm64 ;;
  x86_64) OC_ARCH=x64 ;;
  *) printf 'Unsupported Mac architecture\n' >&2; exit 1 ;;
esac
curl --fail --location --proto '=https' --tlsv1.2 \
  "https://github.com/anomalyco/opencode/releases/download/v1.18.35/opencode-darwin-${OC_ARCH}.zip" \
  --output "$STOCK_OC1/opencode.zip"
ditto -x -k "$STOCK_OC1/opencode.zip" "$STOCK_OC1"
chmod u+x "$STOCK_OC1/opencode"
shasum -a 256 "$STOCK_OC1/opencode"

THALAMUS_OPENCODE_BIN="$STOCK_OC1/opencode" \
THALAMUS_MC_RELAY_EVIDENCE="$PWD/.cortexkit/internal-docs/research/mc-opencode-stock" \
RUSTC_WRAPPER= CARGO_BUILD_RUSTC_WRAPPER= \
cargo test --locked -p thalamus-harness-module --lib \
  opencode::tests::real_opencode_magic_context_lane -- --ignored --exact --nocapture
```

The preflight checks the executable's version. Record the stock checksum
alongside its evidence; a version label alone cannot distinguish a private
branch build. Each live run requires the complete system text in the first
provider request to match Magic Context's accepted system guidance exactly.
Both texts are formed by joining their system segments with single newlines.
After both a relay timeout and an abort, recovery must either
send that accepted guidance or send nothing with a named model-send refusal.

Expected final output:

```text
MC memory and transform: reached fake provider through real module; direct connections=0
MC host facts: system_prompt and provider_response accepted; completion receipts=0
MC native marker: no attempt without an applied compaction; <N> built-in-carrying usage facts named every sent tool; fold advancement NOT exercised
MC relay deadline: named deadline; failed provider sends=0; late results not applied
MC relay abort: named aborted; failed provider sends=0; late results not applied
MC request material: usage fact carried the provider's exact system strings, tools=[] and unobserved_tools=[]; fold advancement NOT exercised
MC stopped: relay_unavailable; provider sends=0; no direct fallback
OpenCode 1.18.35 port 9999: unchanged before/after
1 real module/MC/OpenCode relay end-to-end flow passed
```

The material prompt disables every registry tool, so that request's material is
observable with no tools at all. Earlier prompts carry built-in tools: their usage
facts must name every tool the provider received, split between `tools` and
`unobserved_tools`, with none missing and none extra. OpenCode's registered
`invalid` tool is never sent, so it is never named. No compaction is applied in this flow, so
it is not a crossing-fold proof and never exercises MC's usage-derived bound for
unobserved tools. This live flow has not yet been rerun against MC revision f76234b8.

Deadline and abort controls suspend the real MC process mid-call; the module's
real cancellation/deadline path is exercised. After resuming MC, the next model
request that MC prepares must keep the history MC had already sent to the provider
and the hook outcomes it had already recorded. A stopped-MC control
disables its test launcher before killing it, so daemon restart cannot mask the
outage. The plugin's MC `connectionFile` deliberately names a nonexistent path,
while only the module receives the real connection file. A public-constructor
wrapper rejects any missing injected transport and records actual relay results;
it otherwise delegates unchanged to MC's real adapter. No extra MC route kind
is opened if admission refuses. Port 9999's listener is compared before and after,
including failure cleanup.

The local proof needs three things a sandbox may block. `ckdev_binary` copies each
built binary to a `ckdev-`-named file under `/tmp` before launch, because test
runs never execute `ck-` names or binaries straight from the build directory. The
proof also signals processes and runs `lsof`. It is not
part of the Linux gate. Its scratch-setup controls can run without those services:
```sh
python3 -m unittest -v probes.opencode.test_mc_relay_live \
  probes.opencode.test_user_bridge_live probes.opencode.test_refusal_evidence
```

Failure evidence is retained too. `provider.json` contains the fake provider's
requests even when `prove()` raises. `requests.jsonl` groups each prompt's MC
input/returned view, receipt lineage, completed bridge messages-hook output and
provider body side by side. `views.jsonl` also retains the ungrouped stages,
including refused hooks and whether the original messages array was retained.
These diagnostics do not relax the frozen-prefix or managed-system assertions.
Known launch credentials are redacted before these files are retained.

`opencode.log` and `logs/` include the private OpenCode host's `server.log` and
any OpenCode-owned data/state logs. Stock 1.18.35 can turn an exception thrown
before its processor starts into `UnknownError` with an `err_...` reference;
its error middleware logs that same reference with the actual error and cause.
Both live probes accept a refusal only with zero provider requests for that
prompt, plus either the named refusal in its current reply or an `UnknownError`
whose exact `ref` identifies a retained server record containing
`THALAMUS_MODEL_SEND_REFUSED` in its error/cause fields. A marker in another
record or in old conversation history does not count. Logs are refreshed into
the retained evidence directory before this check; the helper never guesses
from HTTP status or reads an unretained live log. The user-bridge probe retains
logs under a private run directory in
`.cortexkit/internal-docs/research/user-bridge-live/` when `--evidence` is omitted.
Recovery must still preserve the earlier provider-message prefix, and first-turn
and recovery systems must still match MC's accepted managed-system digest.
The HTTP helper preserves non-2xx error bodies as text, even when they contain
JSON. Refusal validation decodes that text before looking up an `UnknownError`
reference; it does not change the shared HTTP helper's return contract.

Evidence containment resolves both the runtime root and each log path, so macOS
`/var/...` and `/private/var/...` spellings do not discard valid logs. Links that
escape the resolved runtime remain excluded. The harness collector now releases
safe held log bytes on its 25 ms idle read timeout, while retaining any suffix
that could still complete a raw or encoded credential across the next read.
Shutdown redaction is unchanged.

Both probes use `REFUSAL_LOG_WAIT_SECONDS = 1.0 + 0.025 + 5.0`: OpenCode's file
logger uses Effect's nominal 1000 ms batch window, the collector's idle flush is
25 ms, and five seconds cover scheduling/I/O. Both probes pass this deadline to
`model_refusal_evidence` in `probes/opencode/refusal_evidence.py`; the comment on
that module's `REFUSAL_LOG_WAIT_SECONDS` constant cites the two timing sources.
This is a bounded polling deadline, not a log-delivery guarantee;
fake-clock tests exercise delayed records beyond the former two-second window.
The collector test uses `StartupLog::open` and a child writing one flushed stderr
line through the actual stdio descriptors, then remaining alive and idle. It
requires the line in the file before producer exit, not after shutdown flushing.
The collector is compiled into `ck-thalamus-harness`: after changing it, rebuild
the module binaries and refresh `THALAMUS_HARNESS_BIN` with the staging recipe
above before a live rerun. Running the library test alone does not replace an
older executable named by that environment variable.

### Relay failure diagnostics and retained logs

The HTTP wire contract is unchanged: transport failures still report the agreed
relay code, and an error MC itself returns (an MC Error frame) reaches the
adapter with its original bytes. Internally the
module assigns a static reason at the failing stage, such as `nonce_missing`,
`root_mismatch` or `route_open_refused`, and preserves the upstream error's
sanitized `code` rather than discarding a route refusal as an unexplained outage.
Each failed request writes one stderr record containing only these fields:

```json
{"level":"warn","reason":"route_open_refused","code":"scope_not_carrier"}
```

No request/answer payload, error message, credential or path enters that record.
Nonce, connection-file, endpoint, connect/authentication, route-open and frame
failures have distinct fixed labels. Missing/mismatched project-root headers
are `root_header_missing`/`root_mismatch`. An error MC itself returns is recorded
as `module_error` with MC's code, without rewriting the response for the adapter.

Module health metrics expose `components.mc_relay.sessions`, keyed like the
existing caller/session health entries. Each open session has `failure_count`
and `last_failure: {reason, upstream_code, timestamp_ms}` (Unix milliseconds).
These are cumulative diagnostics, not a cached assertion that a route is healthy.
Successful calls do not erase a previous failure; closed sessions leave the map.

The probe normalizes its scratch root before constructing project paths. The
module also recognizes two absolute path spellings resolving to the same project
directory (for example `/var/...` and `/private/var/...`); a different project is
still refused before route reuse. The fake core scope already lists reserved
`thalamus-harness` as carrier for both `aft` and `magic-context`; a fixture test
pins this. MC still requires the daemon-stamped reserved harness principal and
an owner-authorized scope owned by reserved `prefrontal-core`. The real-daemon
relay fixture now explicitly asserts those scope fields as well.

On failure, component logs are collected **after child shutdown and before
scratch cleanup**. Redaction removes launch nonces, connection authentication
secrets and host passwords found in the scratch scope/connection/host files,
plus Bearer token strings. The evidence directory has:

- `daemon.log`: the daemon's dated log segments, not its normally empty stdout.
- `daemon-stdio.log`: captured daemon stdout/stderr, including bootstrap failures.
- `module.log`: the harness module's combined stdout/stderr capture, including
  the safe relay warning records.
- `mc.log`: ck-mc's dated fleet logs and captured stdout/stderr.
- `logs/`: retained individual log files; `log-manifest.json` lists source paths,
  copies, existence/byte counts, missing patterns and unreadable files.
- `relay.jsonl`: each relayed request's method and result code; the text of
  errors MC returns is left out.

The pinned daemon's real destinations are
`$XDG_DATA_HOME/cortexkit/run/logs/subc.<date>.log`,
`.../thalamus-harness.stderr.log` and `.../magic-context.stderr.log`; both child
streams use the `.stderr.log` file. ck-mc's own logger writes under
`$XDG_DATA_HOME/cortexkit/magic-context/logs/`. The collector also checks the
runtime-derived log directory and a test-private `TMPDIR` for plugin logs.
Each source's existence and byte count is printed before scratch removal, so
an empty daemon stdout capture cannot hide a missing or unread component log.


## Magic Context native UI (OpenCode 1.18.35, default off)

The module's `mc_ui.enabled` flag opts the private host into both halves:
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
chat messages, call tools, or use `harness.deliver`.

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

### Mac live rerun checklist after repinning

After the staging/build and environment exports above, rerun all of these from
this Thalamus worktree. They require real host executables and Mac process
supervision, so run them on the Mac rather than in the editing sandbox:

```sh
# Real OpenCode 1 + real module + real MC, including deadline/abort recovery:
cargo test --locked -p thalamus-harness-module --lib opencode::tests::real_opencode_magic_context_lane -- --ignored --exact --nocapture
# User-started OpenCode bridge (fake MC/module by default):
PATH="$(dirname "$THALAMUS_OPENCODE_BIN"):$PATH" python3 probes/opencode/user_bridge_live.py
# Real Pi 1.3.0 host and recorded adapter/fake MC (not a real-MC Pi proof):
THALAMUS_PI_BIN=<Pi-1.3.0-release-executable> python3 pi-extension/thalamus/test/live.py
THALAMUS_PI_BIN=<Pi-1.3.0-release-executable> cargo test --locked -p thalamus-harness-module --lib opencode::tests::lanes::real_pi_magic_context_lane -- --ignored --exact --nocapture
# Real OpenCode hidden children, fake MC and fake model:
cargo test --locked -p thalamus-harness-module --lib opencode::tests::historian_live::real_opencode_historian_claim -- --ignored --exact --nocapture
cargo test --locked -p thalamus-harness-module --lib opencode::tests::dreamer_live::real_opencode_dreamer_claim -- --ignored --exact --nocapture
```

A recovery provider send must carry MC-managed system guidance, or the turn must
be refused. The live probe keeps that assertion for both deadline and abort;
MC's retryable refusal after a failed relay call is never permission to send unmanaged history.

### Conversation deletion

For a bridged session, `session.deleted` calls the pinned adapter's
`onSessionDeleted(sessionID)` once through its existing module relay binding,
then disposes it. The event is fire-and-forget: an MC failure logs only
`THALAMUS_MC_DELETE_FAILED` / `delete_failed`, never blocks OpenCode's delete and
never opens a new admission for a repeated delete. Non-bridged sessions are not
sent to MC. Historian and dreamer children bypass MC transformation and have no
MC binding or step-provider state, so deleting the parent does not invent delete
calls for them. Any independently bridged child must use its own binding.
