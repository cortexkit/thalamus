# ck-thalamus-harness

The supervised harness module owns isolated host processes, the delivery receipt
ledger and management operations. Claude Code is **off by default**: an absent
`claude_code` section supplies no Claude adapter. Opt-in configuration in the file
named by `THALAMUS_HARNESS_CONFIG`:

```json
{
  "claude_code": {
    "executable": "/opt/homebrew/bin/claude",
    "mod_dir": "/absolute/path/to/claude-plugin/thalamus",
    "gateway_url": "http://127.0.0.1:8378",
    "model": "claude-sonnet-4-5"
  }
}
```

`harness.open` accepts `harness: "claude-code"`, an absolute `project_root`,
optional `{provider: "anthropic", id: "…"}` model, and the existing scope selector.
Open, deliver, interrupt, close and describe use the existing management surface.
There is one session per authenticated caller across all adapters. Cross-launch
resume and `requires_magic_context` remain named refusals, not claims of managed
history. The unchanged gateway transforms outgoing model history and the mod
installs compaction cuts; the harness module does not duplicate either mechanism.
No real credential acquisition, registration, renewal or unregistration is wired
here. Claude receives only the fixed dummy API key and random `x-ck-instance`
launch identity; real provider access is not activated by enabling this section.
Use a loopback fake provider for verification until the credential/admission gates
below are complete.

The host copies only our mod into private launch state, clears inherited env,
uses private HOME/config/TMPDIR, disables settings sources and built-in plugins,
checks exactly Claude Code **2.1.291**, disables deferred tool search and uses the
recorded-process EOF → TERM → KILL stop ladder. Busy steers use `priority: next`,
never `now`. Queue deliveries stay module-held until turn end and currentness
recheck. Prompt UUIDs are delivery-derived; transcript read-back, not acceptance,
is the landing evidence. Turn-end quality stays **weak**, so core must retain its
quiet-period fallback until real-CLI completion races are verified.

With `native_tools.enabled` and a scope, the frozen owner catalog is exposed by a
per-session loopback MCP server. Its bearer is in a private file, not argv/env.
Tools are routed with their stdout-proven tool-use ID under the session's daemon
scope. Unknown IDs are refused. Subagent tools are refused as
`subagent_scope_unavailable` until core supplies their own scope binding; they
never borrow the parent scope. Host permission asks are denied with a fixed
message until the consent carrier is implemented. Replaced built-ins and
self-scheduling tools are disabled, not silently pre-approved.

## Astrocyte workers

All module-launched Claude sessions in this slice are workers: heads currently
live in the operator's own front end. Private config folders are
`<module data>/claude-workers/w-<32 lowercase hex>`. The module storage descriptor
selects `thalamus-harness`, **not** the gateway's data directory. `roots.json` is
v1 with work class `claude-code-worker`, null `account_ref`, and the exact ordered
format agreed with Astrocyte. It is replaced using a synced temporary file and
rename. Completion is recorded only after confirmed child exit.

The harness reads the adjacent `astrocyte/acks/claude-workers.json` but never
writes into Astrocyte's data. A done root is deleted when acknowledged and at
least one hour has passed **since done_at_ms**, not since the acknowledgement.
Without an ack it is retained for seven days at most. A late ack can therefore
allow immediate deletion. Recovery sweeps process identities before marking
orphan roots done. Maintenance runs even when no new sessions are opened.

## Claude release gates

These gates follow the measured headless design; “open” is not release approval.

| Gate | Status / remaining evidence |
| --- | --- |
| Version pin and stream-json conformance | **Done (implementation/unit):** exact 2.1.291 gate, protocol goldens and scripted runner tests. **Open:** re-run the measured CLI probe/goldens on every version bump. |
| Admin-managed policy settings | **Open:** detect/document MDM and managed-settings policy under settings-sources isolation on a managed machine. Init refuses an explicitly reported nonempty setting source, extra plugins/MCP servers or wrong model. |
| Secrets / gateway credentials | **Done (launch):** dummy-only, scrubbed allowlist, private MCP bearer; no provider-secret configuration input. **Open:** attested gateway registration before spawn, renew/unregister after stop, Claustrum substitution and production secrets/tools-scrub replay. |
| Orphans and tool groups | **Done (host):** identity-checked process ledger, startup sweep and stop ladder. **Open:** real production orphan/tool-group proof; built-in Bash is disabled in this launch, but KILL is not proof of cleanup for every possible native tool. |
| Turn-end races / unsolicited turns | **Done (scripted controls):** queue/lifecycle races, early results, interrupt and child-exit cases. **Open:** pinned CLI races/background-work evidence before upgrading weak to strong. |
| Compaction driving | **Done (runner unit):** compact before held deliveries. **Open:** real gateway + Magic Context threshold/fold-boundary and overflow cut, never an unmanaged summary. |
| Notices | **Done (runner unit):** exact plain text, client_composed, ledger-marked/emulated receipts. **Open:** MC UUID classification and Claude title/user-input accounting. Never isSynthetic. |
| MCP attribution / loading | **Done (unit):** bounded attribution wait, scoped carrier, native tool-use IDs and frozen catalog. **Open:** parallel/many-tools/tool-search production evidence and core's daemon scope binding for subagents. |
| Permission deadlines | **Done (unit):** bounded fail-closed denial; AskUserQuestion denied. **Open:** Cingulate carrier and real-CLI missing-answer/restart behavior. |
| Mod admission | **Done (deferred init check):** reject and stop on extra plugin/MCP/setting source or wrong model, hold later prompts until init validation. **Open:** the first prompt's model request has already left by the time init is checked. Remedy: gateway holds that session's first provider request until the module reports admission; also verify the gateway fact that session.start ran. No undocumented initialize request is sent. |
| Rewrite after death | **Open:** queue-operation-only UUID replay on resume. Cross-launch resume is refused; ambiguous handoffs remain outcome_unknown, not blindly rewritten. |
| Worker classification | **Done (current deployment):** all module-launched Claude processes are workers; v1 roots and fake-clock retention tests. **Open:** before any head launches here, read daemon-stamped head/worker/ephemeral kind from the daemon scope record and label only workers. No caller-declared kind is authorization. |

## Verification

Linux gates: `cargo check --locked --workspace`,
`cargo clippy --locked --workspace --all-targets -- -D warnings`,
`cargo test --locked --workspace --lib --bins`, `cargo fmt --all -- --check`.
The Mac daemon integration gate is
`THALAMUS_SUBCONSCIOUS_ROOT=/Users/sampleuser/.local/share/cortexkit/thalamus/verification/subc031-668dfbde cargo nextest run --locked --workspace -E 'kind(test)' --run-ignored=all`.
Repository guards are `python3 probes/latch_audit.py`,
`python3 probes/ckdev_test_names.py`, `python3 probes/ignored_unit_tests.py` and
`scripts/check-cortexkit-layout.sh`.
The ignored local module test is registered in `probes/ignored_unit_tests.py`:

```sh
THALAMUS_CLAUDE_BIN=/opt/homebrew/bin/claude \
  cargo test --locked -p thalamus-harness-module --lib \
  claude::tests::real_claude_module_session -- --ignored --exact --nocapture
```

It uses the loopback fake Anthropic provider, private HOME/config and a copied
mod, never the operator's `~/.claude`, production gateway or real quota.
`THALAMUS_NODE_BIN` optionally selects the local Node executable. Mutation controls
cover cancelling steer priority, non-atomic roots replacement, premature worker
deletion and replacing the dummy key with a synthetic non-dummy sentinel.
