# Plugin swap and fixed-loader probes

An observational rehearsal, **not a deployment mechanism or a hot-swap safety gate**.
It starts a real OpenCode 2.3.0 server or a legacy Pi 1.5.0 RPC process in private
state trees. All model and harness-module replies come from a loopback stand-in;
no installed login, live store or paid model is used. Production source is never
edited. OpenCode's plugin is copied from this checkout and instrumented only in
those copies. Pi uses a small probe extension rather than the Thalamus extension.

Run on the Linux build server with network access for staging, from the repository
root. When launching through the Agent Foundational Toolkit (AFT) `bash` tool, supply
`runon: "linux,4c,net"` in that tool call:

```sh
bash probes/opencode-linux/fetch.sh /tmp/oc2
python3 probes/plugin-swap/probe.py \
  --opencode /tmp/oc2/opencode \
  --opencode-links \
  --output "$PWD/probe-results/rehearsal"
```

The output directory must not exist. Binary versions must match exactly. The
OpenCode fetcher checks its pinned archive and binary SHA-256. The optional legacy
`--pi <binary>` mode still requires Pi 1.5.0; the current repository Pi lockfile is
not that older pin. Python 3, Node (Pi requires >=22.19), Linux `renameat2` and the
usual npm installation prerequisites are needed. Directory swaps use
`renameat2(RENAME_EXCHANGE)`, not two renames with a missing-path gap. All child
processes are terminated and reaped at the end, including on a probe exception.
Do not run against another server or process, or reuse a live host state tree.

## Fresh-start failure control

```sh
python3 probes/plugin-swap/probe.py --opencode /tmp/oc2/opencode \
  --opencode-startup-bad --output "$PWD/probe-results/startup-bad"
```

This starts with a throwing plugin and the shipping module's 15 built-in tool
removals. It captures the failed `/api/plugin` state that the module's startup
readiness check refuses, then **deliberately bypasses that module check** to send
a direct HTTP prompt with production-style delivery metadata. It does not run
the Rust module or its readiness function. The ordinary swap run leaves native
tool plugins enabled, so its native-tool count is not shipping-config parity.

## Fixed-loader rehearsal (OpenCode 2.3.0 / Pi 1.6.1)

The loader modes use probe implementations, not the production plugin. The host
loads the same entry file as implementation versions change. That entry registers stable tool/hook delegates and serializes calls into the active
version. Its variable `import(path)` points outside the loader's directory to
version folders containing `index.ts` and its static relative `identity.ts`
dependency. A candidate fetches registrations before becoming active; an old
implementation finishes its hook before the next implementation serves a hook.
Only the case-1 write control edits an already published version folder.

On the Linux build server (the Agent Foundational Toolkit `bash` tool's
`runon: "linux,4c,net"` selects four vCPUs with network access for fetching hosts):

```sh
bash probes/opencode-linux/fetch.sh /tmp/oc2
npm ci --prefix pi-extension/thalamus
PI_BIN=$PWD/pi-extension/thalamus/node_modules/.bin/pi
python3 probes/plugin-swap/probe.py --opencode /tmp/oc2/opencode --opencode-loader \
  --pi "$PI_BIN" --pi-loader --output "$PWD/loader-results/main"
```

The original observations are deliberately preserved: repeated import of a
throwing version under Pi can return partially evaluated exports, and denying
only `execute` exposes other native tools directly when the loader disappears.
`PROBE_COMPLETED` is observational, not a safety verdict.

Additional controls authorized after those observations run in fresh processes:

```sh
python3 probes/plugin-swap/probe.py --opencode /tmp/oc2/opencode --opencode-loader \
  --pi "$PI_BIN" --pi-loader --loader-controls --output "$PWD/loader-results/controls"
```

These controls keep a process-wide failed-path set, report it in subsequent
module calls, and refuse to import any failed path again. Before activation they
check the entry's last-statement `complete` export and every implementation
function the delegates call. Throwing, syntax-error and missing-relative-import
versions are each named on two consecutive prompts (all three folders on
OpenCode). A separate raw two-import diagnostic bypasses the blacklist solely to
record the runtime's rejected-module caching behavior. The OpenCode control also
registers the probe tool with `options: {codemode:false, permission:"thalamus"}`
and tries the ordered policy `{"*":"deny","thalamus":"allow"}`, first present,
then dropped. It does not silently replace the original `execute`-only case.

### macOS command (not run by the Linux rehearsal)

From the checkout root, supply the real **2.3.0 macOS binary** as `--opencode`'s
argument. This single command runs original OpenCode cases 1–6, not Pi or the
legacy Linux-only directory-exchange cases:

```sh
python3 probes/plugin-swap/probe.py --opencode /absolute/path/to/opencode-2.3.0 \
  --opencode-loader --output "$PWD/loader-results/macos"
```

It writes `summary.json` and `opencode/{driver.jsonl,plugin.jsonl,host.log,stdout.jsonl,
plugin-polls.jsonl,plugin-listings.jsonl,ses_loader_1-messages.json,
ses_loader_2-messages.json,ses_loader_3-messages.json,opencode.json,
execute-denied-config.json,execute-denied-absent-config.json}`, plus generated
loader/version/auth sources and private host state. The output directory must be
new. No binary is downloaded by this command. Add `--loader-controls` with a
different output path to run only the guarded and allow-only controls. Linux RSS
and macOS RSS both come from `ps -o rss= -p <pid>` in KiB. No macOS result is
implied by the Linux report.

### Cases and stand-in protocol

- OpenCode case 1: baseline A in three folders, then write A's relative dependency
  during a held model response. Case 2: mid-turn tool-answer A→B, next prompts on B,
  and prompt-answer switch to C. Case 3: four bad candidates (throw, syntax,
  missing import, failed registrations fetch), observing A retention. Case 4:
  B→C→A and 20 fresh version-folder switches with RSS samples. Case 5: auth-path-only
  config change during a held turn. Case 6: `{"*":"allow","execute":"deny"}`
  with the loader present and dropped.
- Pi: load the small typed two-file version, then import each of the 21 real
  `head/*.ts` modules from an unmodified copy (sibling dependencies are copied
  too); mid-turn A→B; a throwing version and a subsequent turn. No `ctx.reload()`
  or second process is used. Import success does not test real head setup,
  compaction, tool execution or external authentication.
- The earlier `Capture` model/hold, `Host` process manager, loopback bearer token,
  `TICK`/`SWAP_DONE` markers and evidence layout are reused. The model sees full
  request bodies in `driver.jsonl`, including the actual offered tools. A title
  request in the native dropped-loader case is retained, not counted as a
  managed context request. A one-second dwell after a held mutation is an
  observation window, not a debounce guarantee.
- `POST /oc2/loader/state` receives `{location}` and returns `{wanted:<file URI>}`.
  This setup-only call finds the active version after an auth-triggered rebuild.
- `POST /oc2/registrations` receives `{location,version:<file URI>}` and returns
  `{"sessions":[{"session_id":"ses_loader_1","tools":[{"name":"probe_tick",
  "description":"Record a probe tick","input_schema":{"type":"object",
  "properties":{}}}],"allowed":["probe_tick"]},...]}`. The stand-in returns all
  three known sessions to every location; it does not implement production
  location routing. The candidate retains separate allowed sets and checks them
  on context and tool calls. Stable tools are registered by the loader during
  setup, before setup returns, with `codemode:false`.
- `POST /oc2/probe/prompt` and `/oc2/tools/execute` receive `{session_id,version}`
  and answer `{wanted:<file URI>,accepted:true}`. The tool result is `TICK <URI>`.
  Guarded calls also send `failed_paths:[<URI>,...]` on the next ordinary call;
  versions do not poll. `hydrate` markers retain the exact registration reply.
  This is a probe protocol, not a proposal for the shipping module's wire.
- `/api/plugin` is sampled every 25 ms plus request time. Complete responses are
  retained on change. It describes the default location; the per-session
  `context`/`tool` markers and model bodies establish the other folders' versions.
  RSS includes growing conversation history, Bun and host allocations: its
  per-switch delta is not an isolated module-memory measurement.

Filtered fixture checks (Linux):

```sh
python3 -m unittest discover -s probes/plugin-swap -p 'test_loader_probe.py' -v
python3 -m py_compile probes/plugin-swap/probe.py probes/plugin-swap/loader_probe.py
```

The loader report is
`.cortexkit/internal-docs/investigations/plugin-loader-rehearsal.md`; raw evidence
is beside it under `plugin-loader-evidence/`, uncommitted. When returning a remote
run, archive its output and name that archive in the Agent Foundational Toolkit
`bash` tool's `return_paths` array. Do not
commit the private host-state trees or archives.

## Cases

- `--opencode-links`: three sessions in distinct folders; stable symlink A→B→C→A;
  a throwing target and recovery; auth-link-only swap; a successful target swap
  while the second model request is held; a slow-evaluating target. The config
  keeps the stable URI strings and removes all 15 shipping built-in tool plugins.
  Swaps create a sibling symlink then rename it over the old link, without changing
  the targets. A two-second observation interval precedes subsequent model steps.
- `--opencode-link-controls`: separate whitespace-config, loaded-entry edit,
  imported-file edit and versioned-config-path controls, including a failing new
  path and a two-second top-level evaluation delay.
- `--opencode-location-control`: a semantic config change with unchanged paths,
  explicit `POST /api/location/reload` after link swaps, unanswered question forms
  created through OpenCode's own session form API, recovery and canonical-path
  entry/import edits. It records the live OpenAPI
  schema. The C-entry throw is only an attempted control: check the lifecycle log
  first to establish whether C actually loaded before interpreting that write.
- `--opencode-safety-control`: throw from the known loaded A entry and restore it;
  auth-only versioned config change; unchanged-link location reload; an old-target
  edit after link retargeting; then explicit location reload of the retargeted link.
  These controls separate failed-load retention from code that was never loaded.
- Each link mode starts a separate server, uses all three folders, and polls
  `/api/plugin` every 25 ms plus request time. `plugin-polls.jsonl` retains every
  local-plugin sample; `plugin-listings.jsonl` retains the complete response when
  it changes. The listing is for the server's default location; context markers
  and OpenCode-stored session messages establish what the other folders actually
  ran. An `active` listing alone is not an assertion that a link swap loaded new code.
- OpenCode: baseline; config A-to-B during a multi-tool turn; restore A; edit A's
  entry file; throwing entry-file update at the same path and recovery; atomic
  directory exchange; edit the replacement directory; new config path that throws
  at evaluation; recovery; sign-in stand-in path replacement and throwing path.
  The sign-in stand-in registers an integration key method and a context hook; it
  does not sign into an external provider. These are the legacy cases selected
  when no link-mode flag is given, now run against the 2.3.0 pin.
- Pi: idle and mid-turn entry-file edits; idle and mid-turn atomic directory
  exchanges; a new extension path in settings; and redirecting the explicit path
  through a symlink. Each reload is invoked over RPC with
  `{"type":"prompt","message":"/probe-reload"}`. The command calls
  `await ctx.reload()` and records when the old command frame resumes. The default
  entrypoint suffix is `.ts`, matching our host. To separately examine native ESM
  caching, add `--pi-extension-suffix .mjs` and use a fresh output directory.

Each turn requests three `probe_tick` tools and a final `SWAP_DONE` answer. In a
mid-turn case the model's second request is held before its response, so one tool
has completed and the turn is demonstrably active when files change. OpenCode
gets a one-second observation window before the model is released (this is not
an assertion about debounce latency). Pi reload completes while that response
is held. The hold has a 20-second safety bound; `hold_deadline` in the log means
the intended synchronization failed and the observation must not be trusted.

The stand-in OpenCode module supplies a simple numbered append-only render plan
and enables `asks.act`. A joined request reuses the preceding rendered request's
system text, tools and message prefix, appending only the new messages. Render
reports distinguish that reuse from a new generation's full render. It does not implement the complete
runner, compaction service, billing, outage recovery or provider authentication.

## Evidence and interpretation

- `summary.json`: markers, driver operations, complete model request bodies,
  bridge requests and render reports for each selected host.
- `<host>/plugin.jsonl`: generation evaluation/setup/hooks/cleanup with timestamps
  and the actual runtime PID. OpenCode's cleanup marker is a probe-added setup
  return callback, observing the host's scope lifecycle.
- `<host>/driver.jsonl`: raw timestamped requests and mutation boundaries.
- `<host>/host.log` and `stdout.jsonl`: host stderr and stdout/RPC output.
- `opencode/session-messages.json`: native messages, including terminal outcomes.
- `pi/journal.jsonl`: final journal. Before/after byte length and SHA-256 are
  recorded around each reload, while a mid-turn model response is still held.

When running remotely through AFT's `bash` tool, list the evidence filenames in
that call's `return_paths` array; the remote job does not copy its runtime
directories back automatically. Keep
reports and evidence under `.cortexkit/internal-docs/investigations/`, uncommitted,
and never commit generated `probe-results/` trees (they include runtime state).
The investigation report is
`.cortexkit/internal-docs/investigations/plugin-swap-in-place.md`.

`PROBE_COMPLETED` means the script observed all cases and cleaned up. It does
**not** mean the hosts successfully hot-swapped, that a turn succeeded, or that a
failed plugin was retained. Read version markers, terminal outcomes, request
bodies and host warnings together. An absent reload after a directory exchange
is not evidence that failed-load retention works. A syntax/protocol error or a
deadline exits nonzero and still writes the available summary.
