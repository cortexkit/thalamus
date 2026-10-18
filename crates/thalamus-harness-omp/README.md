# OMP launch, RPC edge and reconciliation runner

This crate is **default-off and not registered in the harness module**. It supplies the first
three OMP adapter slices, not Magic Context support, a tool bridge, or release qualification.
The runner uses `thalamus-harness`'s Adapter contract, ledger, receipts and module-held queue
states; currentness/admission/clock interfaces follow the Pi runner. The shared identity is
`omp`, never a Pi alias.

The exact accepted pair is **`omp/18.11.1` and Bun `1.4.2`**. The retained probes measured
launch, hook refusal and RPC behavior on that pair, not a semver range; see
`.cortexkit/internal-docs/designs/harness-step3-omp.md` §2/§9/§11.
The installed `omp/18.10.4` is deliberately refused.
The caller names the absolute Bun executable and private OMP `dist/cli.js`, not a moving
global `omp` launcher. Both version probes use the private environment and owned group.

## Supported boundary

- A new owner-only tree contains private HOME, agent, cwd, session, temporary and all four
  XDG directories. `config.yml` and `models.yml` contain serialized JSON (a YAML subset),
  never merged user settings. The sole model is an unauthenticated loopback completions
  provider. Non-loopback endpoints and port **9999** are refused.
- The private cwd must have no ambient discovery candidates in any physical ancestor.
  **This is a slice-1 restriction, not the final product context policy.** Project context
  such as `AGENTS.md` is wanted in real use, as in Pi/Claude; global user settings are not.
  Allowing project context independently of project MCP/configuration requires a later gate.
- `--no-tools`, no skills/rules/LSP/discovery, and `--trusted-extension` are OMP flags,
  not guessed Pi equivalents. The packaged plain-JS extension clears and verifies the
  active tools, blocks tool dispatch and compaction, and aborts unadmitted/wrong-model
  request hooks. Ordinary extension load errors and request-hook throws allow OMP to
  continue sending to the model (§2.7), so trusted loading and
  an authenticated handshake are both required. Native builtin/UI factories are **not**
  assumed absent just because discovery is off. Slash commands are not exposed.
- The token is consumed and closed from a private inherited pipe, never an environment
  value. OMP caches shell environments, so deleting an environment secret would be too late.
- Readiness additionally requires the exact v1 advertisement and a safe `get_state`.
  Native generated id/file mapping is persisted without choosing/replacing an OMP id.
   The runner persists the pair beside its independent ledger session id and resumes only
   the recorded file. Its Launcher interface is deliberately not wired to module management.
- A private shell supervisor preserves a live kernel group identity even after Bun exits.
  Stop closes stdin, waits 50 ms, attempts group TERM, waits 50 ms, and always attempts
  identity-checked group KILL, including startup error, timeout, EOF and Drop paths. It then
  reaps the supervisor. Process records include shared owner/group identities and the
  authenticated Bun identity. No `pkill` or name-based process selection is used.
  Detached-group tools, owner crash and restart sweeping are **not qualified** here (§11.5).

Default LF JSONL v1 records are bounded at 1 MiB in each direction. There is no protocol
negotiation or v2 chunk reassembly. Acks, correlated prompt results (including no-run results),
state, settlement, message-end and combined interrupt returns are distinct types. Unknown
UI/events never imply admission or settlement. Queue images and truncation flags are preserved;
an ack is not durable delivery, and a settlement event is not an outcome or a strong turn end.
Fixture provenance is in `fixtures/README.md`; it distinguishes recorded wire bytes from
synthetic projections built using the pinned source schema.

## Delivery and turns

The runner serializes operations per session. It saves a native-entry anchor and one prompt
correlation id before transitioning the shared receipt to `handed_to_host` and writing stdin.
A repeated delivery id never resends an uncertain prompt. Acceptance and streaming messages
are not landing receipts: the runner reopens the recorded native JSONL and matches exact person
text after the anchor, or notice type + delivery detail + exact bytes. Duplicate rows or
outstanding equal person texts stay `outcome_unknown`, including across host loss/resume.
Incomplete files and wrong session headers cannot supply landing evidence.

RPC admission acknowledges accepted input, `prompt_result` reports completion of that specific
input by correlation id, and whole-session settlement reports that all work is idle. These are
independent: completing one prompt can leave other prompts or background work running.
`sessionSettled:false` cannot release a held delivery. `agent_end` never ends a turn.
`session_settled` must be confirmed by `get_state` (settled, no streaming/compaction/queued
messages/pending async work), then each queued item is rechecked for currentness before handoff.
The first handoff reserves activity even before `agent_start`, so only one queued item wakes
an idle session. Busy steers use native prompt+behavior; bare idle input also wakes OMP,
unlike Pi. Turn-end quality grades confidence in whole-session quiescence, not answer quality.
It remains **weak**: fake races do not qualify real extension/background/model paths.

For the design §11 no-run question: local completion and early hook abort reconcile the delivery
to landed only with exact persisted evidence, otherwise `outcome_unknown` (a terminal callback,
not a not-sent claim). They emit no invented agent turn. A true no-run `sessionSettled` result
plus state confirmation can release held work without waiting for an absent settlement event.
Explicit RPC refusal is `not_sent/adapter_refused`. Actual agent turns derive outcome from
local interrupt intent, prompt status and the last assistant stop reason.

Interrupt uses the combined `abort_and_restore_queue`, preserving typed records/images and
truncation flags. Only never-handed module queue items become `withdrawn_by_interrupt`;
handed native inputs lacking unique identity remain unknown unless native history proves landing.
Host exit uses the shared `ExitReason`; it is not a synthetic successful turn end.

The public Adapter reports system notices unsupported until full bridge/accounting qualification
(§3). The lower-level `submit` notice path is available for bridge qualification: it transmits only
`/thalamus-notice <delivery-id>`, not notice bytes in command arguments. These tests use fake
authenticated admission, not a production bridge. Launch integration, MC history, native tools,
optimized transports and owner-death cleanup remain later slices. The existing live test below
covers the host/RPC boundary, **not this runner**, and has not been run for this implementation.

## Discovery sources to separate before project execution

References below are **pinned npm source**, not the upstream moving branch. Unless noted,
paths are under `@oh-my-pi/pi-coding-agent@18.11.1/src/`; they can be read at
`https://unpkg.com/@oh-my-pi/pi-coding-agent@18.11.1/src/<path>`.

| Source | Project / ancestor reads | Global reads and pinned reference |
| --- | --- | --- |
| Standalone context | `AGENTS.md`, `CLAUDE.md` walk cwd upward. Boundary is repo root, HOME or filesystem root. A repo nested below HOME scans past the repo root but excludes HOME itself; a repo rooted at HOME includes HOME. Hidden-named parent directories do not contribute. | `discovery/agents-md.ts:16–22`, `claude-md.ts:16–22`, `helpers.ts:710–777`. Our refusal scans *all* physical ancestors, deliberately more restrictive. |
| Native context/system prompt | Nearest `.omp/AGENTS.md`, `.omp/SYSTEM.md`, `.omp/SYSTEM_TEMPLATE.md` between cwd and repo boundary; native ancestor discovery excludes HOME and temporary-root ceilings. | Agent-dir `AGENTS.md`, `SYSTEM.md`, `SYSTEM_TEMPLATE.md`; `discovery/builtin.ts:80–122,273–298,939–970`. Agent dir is private here. |
| Native MCP | Cwd `.omp/mcp.json`, `.omp/.mcp.json` (not the context ancestor walk). | Agent-dir `mcp.json`, `.mcp.json`; `discovery/builtin.ts:234–242`. Primary writer path is agent-dir `mcp.json`; `@oh-my-pi/pi-utils@18.11.1/src/dirs.ts:1158–1164`. |
| Root MCP JSON | Cwd `mcp.json`, `.mcp.json`, no parent walk. | `discovery/mcp-json.ts:167–183`. |
| Claude context/MCP | Cwd `.claude/CLAUDE.md`; `.claude/.mcp.json`, `.claude/mcp.json`. | Claude config-dir `CLAUDE.md`, `mcp.json` and Claude config-file MCP map; `discovery/claude.ts:59–76,86–107,159–191`. HOME/Claude overrides are not inherited. |
| Codex | Cwd `.codex/config.toml` MCP. | `.codex/AGENTS.md`, `.codex/config.toml`; `discovery/codex.ts:50–52,81–139`. Context is user-only. |
| Gemini | Cwd `.gemini/GEMINI.md`, `.gemini/settings.json` MCP. | Same relative names under private HOME; `discovery/gemini.ts:47–70,128–165`. |
| OpenCode | Cwd `opencode.json`, `opencode.jsonc`, then `.opencode/opencode.json{,c}` MCP/settings. | HOME `.config/opencode/opencode.json{,c}` and `AGENTS.md`; `discovery/opencode.ts:135–182,264–290`. |
| Cursor / Windsurf | Cwd `.cursor/mcp.json`, `.windsurf/mcp_config.json`. | HOME `.cursor/mcp.json`, `.codeium/windsurf/mcp_config.json`; `discovery/cursor.ts:81–102`, `windsurf.ts:68–92`, `helpers.ts:41–96`. |
| VS Code | Cwd `.vscode/mcp.json`, nested `mcp.servers`; project-only. | `discovery/vscode.ts:22–40`. |
| GitHub Copilot context | Cwd `.github/copilot-instructions.md`. | HOME `.copilot/copilot-instructions.md`; override `COPILOT_HOME`; each `COPILOT_CUSTOM_INSTRUCTIONS_DIRS` entry contributes `AGENTS.md`. Both env overrides are scrubbed; `discovery/github.ts:48–99`, `helpers.ts:135–144`. |

`helpers.ts:125–133` constructs cwd-only project paths for the foreign providers; Claude
and Codex have equivalent cwd-only helpers cited above. User foreign-source opt-ins and
path overrides do not authorize reading the operator's HOME: the child sees only the fresh
private HOME and allowlisted environment. `mcp.enableProjectConfig:false` also prevents
project MCP entries from being admitted (`sdk.ts:2501–2535`, `mcp/config.ts:103–152`), but is
not treated as proof that MCP discovery does no reads. The ancestor refusal is a conservative
superset of the named directories/files, not an OS sandbox or certification of future providers.
This table audits the named providers, not completeness of the provider registry. Expanding
this boundary still requires auditing that registry plus plugin/native factories, not merely
removing the refusal. Skills/rules/extensions remain disabled independently of context.

## Mac live test (deferred until disk space permits)

No local Rust build or real-provider call is needed during implementation. To run the live
test later, privately install the measured package using an already provisioned Bun **1.4.2**:

```sh
export THALAMUS_BUN_BIN=/absolute/path/to/bun-1.4.2
"$THALAMUS_BUN_BIN" --version  # must print 1.4.2
export OMP_SCRATCH="$(mktemp -d /tmp/thalamus-omp.XXXXXX)"
mkdir "$OMP_SCRATCH/home" "$OMP_SCRATCH/install"
(cd "$OMP_SCRATCH/install" && \
 HOME="$OMP_SCRATCH/home" BUN_INSTALL_CACHE_DIR="$OMP_SCRATCH/cache" \
 "$THALAMUS_BUN_BIN" add --exact @oh-my-pi/pi-coding-agent@18.11.1)
export THALAMUS_OMP_BIN="$OMP_SCRATCH/install/node_modules/@oh-my-pi/pi-coding-agent/dist/cli.js"
cargo test --locked -p thalamus-harness-omp --lib \
  host::tests::real_omp_private_host -- --exact --ignored --nocapture
```

`bun add --exact` creates the scratch manifest/lock and installs **18.11.1** there; it never
updates global OMP. To replay that private install, use `bun install --frozen-lockfile` in the
same scratch `install` directory with the same private HOME/cache. OMP itself runs with a
different, newly created private tree; it never reads the installation HOME or user config.
The live test starts its own ephemeral loopback fake provider, answers one prompt, holds a
second request, queues a follow-up, performs combined interrupt, confirms quiescence and
verifies that both authenticated Bun and supervisor PIDs are gone after stop.

If a prebuilt Mac lib-test executable from this crate revision is available, avoid a local build entirely:

```sh
"$THALAMUS_OMP_TEST_BIN" host::tests::real_omp_private_host --exact --ignored --nocapture
```

Keep the two runtime/CLI environment variables exported for either command. The ignored
test is registered in `probes/ignored_unit_tests.py` under `LOCAL_HOST_BINARY` and fails
loudly when either binary is absent or the version pair is wrong.
