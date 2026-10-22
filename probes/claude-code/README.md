# Private Claude Code live step check

`live_step_check.py` runs the installed Claude Code against private copies of the
daemon, Magic Context (MC), gateway, bundle and SQLite fixture. It does not attach
to a running daemon. The scratch root is owner-only under `$TMPDIR` (or `/tmp`),
and is deleted after shutdown. Failed `--drop-check` runs additionally retain an
owner-only folder of redacted diagnostic logs beside the JSON report.

## Build and run

From the repository root, build the **release** gateway and the existing replay
control client (Rust/Cargo, Python 3.9+, Node and Claude Code are required):

```sh
cargo build --release -p thalamus-module --bin ck-thalamus
cargo build --release --locked --offline --manifest-path probes/cc_step_replay/Cargo.toml
```

The control client defaults to
`probes/cc_step_replay/target/release/cc-step-replay-control`; `--control` can name
another build of that same helper. Use a real advertised `--bundle` file, not a
JSON-equivalent reconstruction. Fixtures are copied, never modified in place.

**Live command for the operator** (uses the normal Claude OAuth login; this
command was not run during development):

```sh
python3 probes/claude-code/live_step_check.py \
  --daemon "$PWD/.replay-inputs/ckdev-subc" \
  --mc "$PWD/.replay-inputs/ckdev-mc" \
  --mc-store "$PWD/.replay-inputs/context-v100.db" \
  --gateway "$PWD/target/release/ck-thalamus" \
  --bundle "$PWD/.replay-inputs/bundle.json" \
  --output "$PWD/probes/claude-code/live-step-report.json"
```

Defaults: `--claude /opt/homebrew/bin/claude`,
`--model claude-sonnet-5-5`, `--wait-seconds 330`. The tested CLI is 2.1.291.
Without `--fake-upstream`, **no `AIPROXY_UPSTREAM_HTTP` override is set**: the
gateway uses its normal Anthropic HTTPS transport. Live mode preserves `HOME`
and `CLAUDE_CONFIG_DIR` for login, does not inject a key, and costs real quota.
It does not enable the gateway's separate credential-substitution service.

Development/proof command, using only a loopback fake provider and dummy key:

```sh
python3 probes/claude-code/live_step_check.py \
  --daemon .replay-inputs/ckdev-subc --mc .replay-inputs/ckdev-mc \
  --mc-store .replay-inputs/context-v100.db --gateway target/release/ck-thalamus \
  --bundle .replay-inputs/bundle.json --fake-upstream --wait-seconds 305 \
  --output probes/claude-code/live_step_fake_report.json
```

Fake mode uses private HOME/config and synthetic thinking signatures. It proves
the plumbing, **not Anthropic's acceptance of real signatures**. There is no
short-TTL gateway switch: expiry is strictly after five minutes from the previous
response's clean completion. A `--wait-seconds 0` smoke run normally exits 2
because it cannot observe expiry, not because its upstream failed.

**Current fixture result:** the fake run exits **1**, not a successful rebuilt
dispatch. Its JSON report is generated locally, not committed. MC answers
`compaction_message` on expiry, but
the gateway refuses it with `endpoint_range_to`: coverage/source ordinal **8**,
range **0..11**, endpoint part index **1**, message part count **2**, role
**assistant**, `partial_message_cut=false`. The unchanged check requires
`source.ordinal + 1 == range.to` (9 versus 11). That attempt reaches no provider;
Claude's subsequent `noop` retry receives 200 but cannot make the check pass.
This is a reproducible range/endpoint disagreement, not proof that Anthropic
accepted a rebuilt prefix. Gateway safety/verification conditions are unchanged.

## Sequence and isolation

The default route is a Read of a small scratch file, a plain follow-up, the wait,
then another plain follow-up. Later invocations use `--resume <session id>` only,
not a simultaneous `--session-id` or `--continue`. A fresh `x-ck-instance` token
routes all requests through the private gateway. Only Read and the private MCP
tool are offered/allowed; stdin is disconnected so shell input cannot become
part of the prompt.

Claude receives `--setting-sources=`, private settings disabling hooks and bundled
skills/plugins, `--disable-slash-commands`, `--no-chrome`, and
`--mcp-config <private file> --strict-mcp-config`. The only MCP server is `subc`,
running `ctx_reduce_mcp.py`; it merely answers `ok` and never contacts a daemon.
Its wire tool is exactly `mcp__subc__magic-context_ctx_reduce` with the pinned
canonical schema. The person's own MCP bridge is not loaded. Machine-managed
Claude policy still applies. `--bare` is deliberately not used because it
disables OAuth/keychain auth; `--safe-mode` also disables the explicitly supplied
MCP tool. The Chrome native-host file is fingerprinted before/after. The scratch
project's own persisted transcript directory is removed, not other sessions.

`--with-drop` opts into Read followed by `ctx_reduce` with the actual rendered
numeric tool-result tag. **The supplied MC step-lane build does not render tags**,
so this is off by default and cannot currently prove an enqueue. It never guesses
tag IDs; fake mode returns `missing_rendered_tag` when the tag is absent.
`--context-limit-tokens N` passes `AIPROXY_CONTEXT_LIMIT_TOKENS` to the gateway
and records N in the report. Around 22000 can exercise MC's force band once tag
rendering is supported. This changes the soft budget, not the model's real hard
limit. The soft-limit override does not waive the requirement for an expired-cache
rebuild to be dispatched and accepted before the check can pass.

## Reading the report

Each turn lists upstream statuses, model/thinking configuration, drop-block
control presence, signed-block counts/hashes, beta entries and deduplication,
request/response lengths/hashes, exact tool-surface match and dropped-placeholder
boolean. No prompt, result, thinking text or signature is copied to the report.
The decision rows include MC call counts and the gateway's recorded
`step_timing.prefix_rebuilding` / `step_timing.mc_step_answer`; the last status
page supplies these fields if paged. Rows from locally rejected attempts are
retained even if a CLI retry subsequently succeeds without forwarding that attempt.

**Live beta is reconstructed**, not observed: the provenance field says it is
calculated from the captured inbound beta and the gateway's binding decision.
In fake mode the provider observes the actual outbound header and checks it
against that reconstruction. Live upstream status/error type is real provider
evidence. Rewritten 400/422 errors are captured privately even though the gateway
returns its unchanged synthetic 503 to Claude; the probe stops CLI retries.

Exit **0** requires every upstream response to be 2xx, plus a turn-3 decision
recording both `expired_cache` and `compaction_message` whose **same exchange**
was `rewritten`, dispatched, and accepted with 2xx. A fenced rebuild followed by
an accepted `noop` retry cannot pass. Exit **1** means a non-2xx provider status
(with its error type, if supplied), or an observed expiry without an accepted
rebuilt dispatch. The report names any fenced rebuild and preserves the gateway's
structural reason in clear, including non-content endpoint geometry. Exit **2**
means the required measurement could not be made. Raw captures and CLI logs are
sensitive and transient; none are preserved in the report.

Unit tests: `python3 -m unittest discover -s probes/claude-code -p 'test_live_step_check.py' -v`.

## End-to-end tagged drop (`--drop-check`)

This separate scenario reuses the same private daemon, copied MC store, gateway,
MCP tool, capture-time email/home/username scrubber and cleanup. Do not combine it
with `--with-drop` or `--g8-output`. It does **not** measure timing or wait for cache
expiry. It defaults `--context-limit-tokens` to **24000**, the real reduced soft
geometry, without changing the hard limit or overriding MC's protection policy.

Use the staged candidate MC build below (the abbreviated commit in its version
string is identification, not a ref in this repository). Build a **debug gateway
with `replay-harness`**: the existing control client's `session-status` command
uses `replay.mc_session_status` to query the selected lineage's attested MC client.
A release gateway cannot provide this evidence. The feature cannot be built with
debug assertions disabled. No gateway code changes are needed.

On the Mac, from the repository root:

```sh
export MC_DROP_INPUT=/Users/sampleuser/Work/Projects/CortexKit-scratch/mc-cc-800946a1
export DROP_DAEMON="$PWD/.replay-inputs/ckdev-subc"
export DROP_GATEWAY="$PWD/target/debug/ck-thalamus"
export DROP_CONTROL="$PWD/probes/cc_step_replay/target/release/cc-step-replay-control"
export DROP_BUNDLE="$PWD/probes/claude-code/live-step-report-drop-bundle.json"

(cd "$MC_DROP_INPUT" && shasum -a 256 -c SHA256SUMS)
"$MC_DROP_INPUT/ckdev-mc" --version
cargo build --locked -p thalamus-module --bin ck-thalamus --features replay-harness
cargo build --release --locked --offline --manifest-path probes/cc_step_replay/Cargo.toml

python3 probes/cc_step_replay/replay.py \
  --daemon "$DROP_DAEMON" --mc "$MC_DROP_INPUT/ckdev-mc" \
  --mc-store "$MC_DROP_INPUT/context-v100.db" \
  --gateway "$DROP_GATEWAY" --control "$DROP_CONTROL" \
  --discover-bundle "$DROP_BUNDLE" --no-latency
```

Expected integrity/discovery output (build logs omitted):

```text
ckdev-mc: OK
context-v100.db: OK
ck-mc 0.1.0 (800946a1…) [claude-code-candidate-advertised]
discovered Claude Code bundle 1025 bytes sha256 732250af8539e065476c78253ed61e0f5cf15c1a3a552c7a71c53caf92810fc9
private daemon, copied store and logs deleted
```

The MC executable SHA-256 is
`f6af383d1377f596ca3392c3998258675498431a9843218337470366be450e18`;
the schema-100 fixture SHA-256 is
`7aaa7b583c9a7820c3bd545fb61b2094723fa480447c596612d38f1ff0e4531f`.
Verify the discovered bundle before either run; do not reconstruct equivalent JSON:

```sh
python3 - "$DROP_BUNDLE" <<'PY'
import hashlib, pathlib, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
assert len(raw) == 1025
assert hashlib.sha256(raw).hexdigest() == '732250af8539e065476c78253ed61e0f5cf15c1a3a552c7a71c53caf92810fc9'
print('advertised bundle: 1025 canonical bytes, expected SHA-256')
PY
```

First run deterministic fake mode, then real mode (normal Claude OAuth login,
real quota; neither command was executed in the development sandbox):

```sh
python3 probes/claude-code/live_step_check.py \
  --daemon "$DROP_DAEMON" --mc "$MC_DROP_INPUT/ckdev-mc" \
  --mc-store "$MC_DROP_INPUT/context-v100.db" \
  --gateway "$DROP_GATEWAY" --control "$DROP_CONTROL" --bundle "$DROP_BUNDLE" \
  --drop-check --fake-upstream \
  --output probes/claude-code/live-step-report-drop-fake.json

python3 probes/claude-code/live_step_check.py \
  --daemon "$DROP_DAEMON" --mc "$MC_DROP_INPUT/ckdev-mc" \
  --mc-store "$MC_DROP_INPUT/context-v100.db" \
  --gateway "$DROP_GATEWAY" --control "$DROP_CONTROL" --bundle "$DROP_BUNDLE" \
  --drop-check \
  --output probes/claude-code/live-step-report-drop-real.json
```

Each successful command is silent and exits **0**, writing an owner-only report.
The marker turn reads a file with a fresh 24-character random token; neither the
prompts nor the report include that token. Turn 2 asks for one exact target tag.
The fake provider finds the tag on the marker-bearing Read result, discovers the
tool's wire name from the received tools, and emits the actual `tool_use`. Missing
or ambiguous tags fail with 422, never a guessed tag. Real mode records only the
numeric `drop` expressions actually returned by the provider, not a claimed call
in assistant prose. Both modes then send five substantial ordinary context notes,
with up to six additional notes if needed to reach a rewriting pass (13 turns
maximum). There is no synthetic usage inflation or policy override.

The fake selects the newest **user-role** message even when the gateway appends a
system-role message. It emits the Read tool declared in that request, with the
absolute scratch file path supplied by the probe, and waits for the correlated
marker-bearing tool result before returning text. The drop-turn tag lookup then
examines that Read result. `drop_request_shapes.json` retains only recorded role
orders; the streaming regression test supplies synthetic text, executes the
requested file read, sends its result back, and checks the subsequent drop call.

The first Mac attempt measured one `compaction_message` on turn 1, before any
marker read or filler, followed by twelve `noop` answers at `usable_soft=24000`.
That is **not** evidence that filler reaches a rewriting pass. Later stored token
estimates were only 32–63; the fake currently reports 50 input tokens, not measured
provider usage. Fixing dispatch should first establish a real Read and a queued
drop, but filler alone is not expected to guarantee application under that usage
feedback. Rerun the fake command above and inspect the post-enqueue step answers;
if they remain `noop`, the bounded check must still fail rather than claim a drop
was applied. Neither the policy floor nor the usage counter is overridden to
manufacture a successful result.

Success requires all of the following:

* A model call names the observed marker tag; gateway counter deltas show positive
  `intercepted`, `queued`, `resolved` and `server_queued`, no delivery/parse errors,
  and no unresolved calls. Zero drops can never pass.
* The report's `drop_check.first_absent_turn` names the first later turn whose
  forwarded body contains no marker anywhere, while the original Claude request
  still contains it. All forwarded requests from the first Read result until that
  point contain it; none afterwards do. Requests before the Read result exists
  are intentionally excluded from that presence interval.
* The disappearance's **same exchange** is recorded as `rewritten` with MC answer
  `compaction_message`. A fenced attempt followed by a successful `noop` cannot
  substitute for it. Every upstream response is exactly **200**, the canonical
  tool surface is present, and signed thinking is measured and byte-identical
  between each original and forwarded request (including JSON spelling).
* MC status has `admission_tags: true` on every turn (the MC wire field is
  `admission_tags.enabled`), and records `pending_drop_count` and `tag_count`.
  Pending drops must be observed at >=1 before the disappearance, and at 0 on
  that turn. MC exposes neither tag ids nor an applied-drop counter in this build;
  the pending transition plus marker absence is the application evidence.

The report contains counts, booleans, numeric tag expressions, checksums and fixed
structural labels, plus a redacted enqueue-refusal error on failure. It never copies
the marker, signatures, clear session identifiers, or raw MC status.
`gateway_step_snapshot` contains
only the **last stored** applied range and numeric geometry/estimate for that turn;
it is not a per-exchange range history. `step_answer_counts` counts gateway
decisions by `noop` or `compaction_message`; `every_measured_step_rewrites_prefix`
is true only when all recorded decisions answered `compaction_message`.
`last_mc_step_answer` is the last recorded nonempty answer kind, and
`last_prefix_rebuilding` is the final decision's cache/model rebuild reason.
MC's old `pass_trace.scheduler_history` is not populated on this lane and is not
read. Execute/force band names are not exposed, so `last_mc_pass_band` explicitly
says so rather than inferring a band from the answer. The resolved protected floor
and provenance are **not reported by MC at this build**; no floor value is inferred.
`future_step_lane_status` is the single reserved extension point for a later MC
status block. These unavailable fields are not claimed as successful measurements.

If no application is seen after the six extra turns, exit **1** with
`drop_not_applied_within_bound` (or `drop_not_delivered` for zero calls/deliveries).
The report retains the last recorded step answer and rebuild reason. Exit **2**
means required evidence is unavailable, for example missing MC status, disabled
tagging, or no observed pending transition; a vanished marker alone cannot pass.
No live result is claimed until the operator runs both commands above.

### Failure diagnostics

A failed `--drop-check` stops the private processes, collects diagnostic logs, then
deletes the private root as before. Successful runs retain no log folder. The
failure report's `failure_evidence.folder` names a new `cc-drop-failure-*` directory
**relative to the report's parent directory**. It is mode **0700**, with mode
**0600** files; existing evidence is never overwritten.

The allowlisted sources are:

* Gateway log segments in `<private>/logs/*.log`. The shared harness sets
  `AIPROXY_STATE_DIR=<private>/state`, and the gateway derives its log directory
  from that state's parent.
* `<private>/daemon.log`, the daemon launcher stdout/stderr capture.
* Dated daemon logs in
  `<private>/data/cortexkit/run/logs/subc.<date>.log`.
* `<module_id>.stderr.log` captures found under the private root.
* Regular files under `<private>/data/cortexkit/magic-context/logs`.

Each `failure_evidence.sources` entry records existence and total source bytes,
including an explicit false/zero entry when no matching file exists. Its `files`
list records each source's existence and original size, a hash of its private-root
relative path, the retained filename/size/checksum, and any fixed collection error.
Source filenames are hashed because MC filenames can identify sessions. Symlinks
are not followed. Only the last **8 MiB per file**, starting at a complete line,
are eligible for retention; `truncated` and `complete` disclose any loss.

Redaction removes the run marker, credential values learned from environment
variables and the private daemon connection, bearer credentials, recognizable
token formats, and credential-assignment lines (including escaped JSON). It does
not copy raw gateway captures, Claude debug/turn transcripts, stores, or personal
OAuth configuration. Diagnostic logs can still contain other sensitive context:
keep this owner-only folder private and review it before sharing.

The fixed report field `reduce_enqueue_failure` is null when no matching warning
was captured. Otherwise it contains the last collected `reduce`-target
`enqueue failed (session=..., tool_use_id=...): ...` error text after redaction,
`session_sha256`, and an error-truncation boolean. Neither the original session id
nor tool-use id is exported in that field. Errors are capped at 4096 characters.
Evidence collection errors do not overwrite the original measurement failure;
they appear as fixed exception names under `failure_evidence` instead.

### Offline gates and mutation controls

Run the same Python discovery gates used by the probe READMEs, then the CI
catalogue validator (Python and Node versions are printed for the test record):

```sh
python3 --version
node --version
python3 -m unittest discover -s probes/claude-code -p 'test_*.py' -v
python3 -m unittest discover -s probes/cc_step_replay -p 'test_*.py' -v
ckdev-mutate check
```

The Claude Code discovery command should collect 48 unit tests and finish with
`Ran 48 tests` / `OK`; replay discovery should collect 113 and finish with
`Ran 113 tests` / `OK`. These counts confirm offline test collection, not live
drop measurements. `ckdev-mutate check` exits 0 with
`Catalogue anchors checked; verified 432 rows; 50 rows not verified`. The latter
are platform-specific rows or command rows without a `list_command`, including
these two new Python rows; their test names are exercised by the manual proofs.
The append-only controls
`cc-live-drop-marker-presence` and `cc-live-drop-bounded-fail-closed` neutralize,
respectively, the actual forwarded-body marker predicate and the bounded failure
guard. Each has a named unit test and is manually checked with an EXIT trap that
restores the staged source, touches it, and confirms an empty `git diff --stat`.

## Reminder placement probe (Mac, fake providers only)

`reminder_live_probe.mjs` runs the installed Claude Code and the unchanged Thalamus
plugin through a private **real gateway and daemon**. Both the Anthropic upstream
and Magic Context are fixtures. Supply Mac-native, already-built binaries; the
probe never builds or deploys anything. The fake Magic Context is the
`fake-async-provider` binary from `probes/cc_step_replay/Cargo.toml`, and the
control and bus launcher are `cc-step-replay-control` and `replay-bus` from that
same manifest. The gateway binary must be built from a commit that serves Magic
Context's reminder sends (`crates/thalamus-module/src/reminders.rs`).
`nats-server >= 2.10` must be on `PATH` for the private bus launcher.

With those executable paths exported, the exact command is:

```sh
node probes/claude-code/reminder_live_probe.mjs \
  --daemon "$CKDEV_SUBC" \
  --gateway "$CKDEV_THALAMUS" \
  --control "$CC_STEP_REPLAY_CONTROL" \
  --fake-mc "$FAKE_ASYNC_PROVIDER" \
  --bus "$CKDEV_CKBUS" \
  --bus-launcher "$REPLAY_BUS" \
  --claude /opt/homebrew/bin/claude \
  --output "${TMPDIR:-/tmp}/thalamus-reminder-$(date +%s)"
```

The probe reports Claude Code's installed version (2.1.291 is the intended
baseline). It asks for `claude-sonnet-5-5`, which the fake upstream answers: on 5.x
models Claude Code sends its Environment block as a separate system message, which
is where the gateway reads the session's project folder. The
private MCP config is `{"mcpServers":{}}`; no MCP server is launched.
It asks the fake model for one private Bash call. That tool signals the fake
Magic Context to send a reminder, under the identity the private daemon attests
for it, then waits for the gateway to accept it before completing. The plugin's normal tool-completion hook
collects the reminder. A byte-preserving loopback relay captures Claude Code's
native request before gateway rendering; the fake Anthropic server captures the
model-facing request; the attested fixture also reads the gateway's runner history.

`report.json` separately reports exact equality at the plugin handoff, native
request and `session.read`, plus the text block's message/block indices and whether
it shares a user message with tool results. `descriptorsRead` is the fixture's
`media: "descriptors"` read of the same history through the daemon: every message's
`digest` and `part_digests` checked against the inline page's content digests, and an
unknown `media` refused; the probe passes only with no problems listed. Model-facing observations include the
**actual text**, base64 UTF-8 and assigned tag number: the gateway tags user text
before forwarding it to the model, so model-facing equality is reported, not assumed.
The private output directory retains native/model request captures, history and
logs on failure as well as success. No real credentials are inherited.

All services bind ephemeral loopback ports; port 9999 is rejected. Claude Code uses
private HOME/config/XDG directories, an empty strict MCP config, `--no-chrome`, and
only the Bash tool. The probe fingerprints all of the operator's `~/.claude`, the
Chrome native-host launcher (including a symlink's file target), and Chrome's
native-messaging manifests before and after. Any change fails the probe; it never
rewrites or restores operator files. The probe must be run while other Claude Code
processes are not changing those files, otherwise the integrity check correctly
reports the concurrent change. It stops its private process groups on exit and
never installs a plugin or edits Chrome's launcher.

Linux-only checks for the probe helpers:

```sh
node --test probes/claude-code/reminder_live_probe.test.mjs
cargo check --locked --manifest-path probes/cc_step_replay/Cargo.toml --bin fake-async-provider
```
