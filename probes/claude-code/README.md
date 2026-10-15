# Private Claude Code live step check

`live_step_check.py` runs the installed Claude Code against private copies of the
daemon, Magic Context (MC), gateway, bundle and SQLite fixture. It does not attach
to a running daemon. The scratch root is owner-only under `$TMPDIR` (or `/tmp`),
and is deleted after shutdown; only the JSON report is retained.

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
