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
    "gateway_registration": true,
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
Gateway ownership is a separate opt-in: `gateway_registration` defaults to false,
and the gateway installs its clients only with `AIPROXY_UPSTREAM_CREDENTIALS=1`.
With both enabled, the harness registers before spawning, reports admitted/refused
after validating `system:init`, renews every 30 seconds (120-second lifetime), and
unregisters only after confirmed child exit. Registration or renewal failure stops
admission; no provider secret is returned to the harness. Claude receives only the
fixed dummy API key and random `x-ck-instance` launch identity.

The gateway exposes `instance.register`, `instance.renew`, `instance.admission`
and `instance.unregister` only to daemon-attested `reserved:thalamus-harness`:
the supervising daemon verifies the module's launch nonce and stamps the route's
principal. A caller name in a request body or a Claude Code header cannot grant
that identity. Register carries `instance_token`, `native_session_id`, `credential_source:
"claustrum"`, `provider: "anthropic"`, `harness: "claude-code"`, `model`, and
`lifetime_ms`. Renew carries the two identity fields and `lifetime_ms`; admission
carries the identity fields and `status: "admitted" | "refused"`; unregister
carries the identity fields. Tokens are indexed by digest, not persisted or logged;
nonsecret account affinity remains in the gateway's binding journal. Expired and
unregistered identities retain bounded tombstones, and orphan dummy keys are
refused even before startup restores any registration.

Pending provider requests wait at most 30 seconds per request, not from session
open. A timeout returns 503 `upstream_credential_unavailable`; a late admission can
release a retry. Explicit refusal is sticky and renewal cannot reopen it. Ordinary
unregistered traffic has no admission wait, credential lookup, or auth adaptation.
Registered exchanges disable production captures before any request write, including
provider echo bodies/headers and error branches; ordinary captures remain enabled.

**Real subscription Messages sends still return 503.** Production uses
`RejectUnverifiedShape` until a captured native OAuth request establishes Claude
Code's subscription-compatible identity/billing system-prefix layout, and its
reviewed validator lands in a separate privacy-sensitive slice. Successful exchange tests inject an
explicit fake-shape gate, fake Claustrum and fake routing; they do not authorize a
real subscription send. The gateway's real Claustrum read grant is an activation
prerequisite, not granted by this implementation. Background registration selects
only Claude subscriptions. Platform registration is not built: a later additive
field must require explicit operator opt-in; paid API keys never serve as overflow.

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
| Secrets / gateway credentials | **Done (wiring/fakes):** attested pre-spawn registration, renewal, admission report and post-exit unregister; dummy stripping, sticky fenced account, one 401 report/no resend on unchanged credential, per-dispatch routing observations, capture suppression and upstream-echo sentinel scan across captures/logs/decision log/`proxy.status`. **Open (activation):** Claustrum owner read grant, native OAuth fixture/validator, real subscription canary and production tools-scrub replay. Platform registration deliberately not built; requires later explicit operator opt-in, never overflow. |
| Orphans and tool groups | **Done (host):** identity-checked process ledger, startup sweep and stop ladder. **Open:** real production orphan/tool-group proof; built-in Bash is disabled in this launch, but KILL is not proof of cleanup for every possible native tool. |
| Turn-end races / unsolicited turns | **Done (scripted controls):** queue/lifecycle races, early results, interrupt and child-exit cases. **Open:** pinned CLI races/background-work evidence before upgrading weak to strong. |
| Compaction driving | **Done (runner unit):** compact before held deliveries. **Open:** real gateway + Magic Context threshold/fold-boundary and overflow cut, never an unmanaged summary. |
| Notices | **Done (runner unit):** exact plain text, client_composed, ledger-marked/emulated receipts. **Open:** MC UUID classification and Claude title/user-input accounting. Never isSynthetic. |
| MCP attribution / loading | **Done (unit):** bounded attribution wait, scoped carrier, native tool-use IDs and frozen catalog. **Open:** parallel/many-tools/tool-search production evidence and core's daemon scope binding for subagents. |
| Permission deadlines | **Done (unit):** bounded fail-closed denial; AskUserQuestion denied. **Open:** Cingulate carrier and real-CLI missing-answer/restart behavior. |
| Mod admission | **Done (wiring/tests):** init validation reports admitted/refused through the attested gateway; all registered provider endpoints hold before capture/send for up to 30 seconds per request, with refusal/timeout forwarding nothing. Idle-open, timeout then late admission, refusal then renewal, and ordinary no-wait traffic are covered. **Open:** real gateway fact that the mod's `session.start` ran and production CLI replay; init is not proof of that hook fact. No undocumented initialize request is sent. |
| Rewrite after death | **Open:** queue-operation-only UUID replay on resume. Cross-launch resume is refused; ambiguous handoffs remain outcome_unknown, not blindly rewritten. |
| Worker classification | **Done (current deployment):** all module-launched Claude processes are workers; v1 roots and fake-clock retention tests. **Open:** before any head launches here, read daemon-stamped head/worker/ephemeral kind from the daemon scope record and label only workers. No caller-declared kind is authorization. |

## Verification

### Agent moves and Engram's session door

The module announces `agent-data/v1` with a bulk, non-agent-facing internal
service. `agent_data.describe` declares `opencode-session`, `pi-session`, and
`claude-code-session`; ref kinds belong in that reply, not a new manifest field.
Only Entorhinal may invoke the participant: the daemon verifies that module's
launch identity and stamps `reserved:entorhinal` on the route binding. Identity
fields in a request body confer no authority.

The ledger's transfer steps use Engram's `session-door` internal service as
`reserved:thalamus-harness`. The SDK presents the daemon-issued supervised
launch nonce to authenticate the module, not a direct or session caller:

| Step | Door operation and readiness condition |
| --- | --- |
| prepare | Read back the previous baseline and `session.cover` it before freezing. A session's first snapshot has no previously exported bytes, so there is no prior range to cover. |
| export | Read back any durable prefix (also after a lost reply), then append only the missing bytes with `session.admit`. Each chunk is at most `3 MiB - 17 - len("reserved:thalamus-harness")` bytes. `session.cover` must confirm the exact end is cloud-covered before export advances. |
| import / diverged | Page `session.read` with `cutId`, starting at zero and ending exactly at the sealed `streamEnd`. Verify the manifest's SHA-256 digest before staging or comparing local state. |
| activate / abort / release | Keep the existing lease-fenced SQLite transactions, native-copy equality checks, fork checks, and tombstones. No door handoff is performed by this participant. |

Streams are named by the daemon principal, never by a caller-supplied stream
field. Container refs remain derived from harness, verbatim project root and
native session id: OpenCode and Pi never share a container even if their native
ids match. `cut.*`, handoff, takeover and accept are Entorhinal's operations;
this participant calls only `session.admit`, `session.read`, and `session.cover`.
Native conversation files remain external data: the snapshot moves receipt and
steer state plus the native cut check, not those files. Missing/behind native
copies still block activation; a receiving copy that moved ahead is still a fork.

**The cloud round trip is proven only against the CI fake session door.** Tests
enforce chunk limits, per-principal streams, sealed digests and caller admission,
and run export → cover → import → activate without calling live Engram on this
Mac. A real cross-machine/cloud move is not proven: it needs a second enrolled
device, which does not exist yet. `AGENT-DATA.md`'s "Door boundary deliberately
not wired" section describes the previous implementation with no network adapter;
this section supersedes
that transport status, not the local activation/refusal rules.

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
