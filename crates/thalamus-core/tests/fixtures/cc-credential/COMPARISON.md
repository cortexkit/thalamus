# Native request-shape evidence addendum

This adds the missing dummy-key measurement to §3 ("Evidence and the measurement
boundary") and §9's requirement to record native dummy-key requests before enabling
subscription forwarding in `cc-claustrum-credential-design.md`. It supersedes only the design's statement
that the pinned dummy-key body had not been measured. It does **not** claim a live
subscription acceptance test or alter the design's prohibition on body rendering.

## Sources and limits

* Dummy-key evidence: seven fixtures recorded with the installed **Claude Code
  2.1.291**, the host's private HOME/config/mod and settings-disabled launch,
  Sonnet 4.5, the loopback fake provider,
  and synthetic main, Bash/tool-result, and Agent/MCP/tool-result turns. See
  `PROVENANCE.md` and `recording.json` for the launch and privacy boundary.
* Subscription reference: privately supplied `cc-oauth-shape-reference.json`,
  summarizing **271** signed-in requests (213 at 2.1.282, 33 at 2.1.287, 25 at
  2.1.291). The reference is intentionally not committed. It contains only the
  first 48 characters of the first two system blocks, block counts, key names,
  beta values, stream/thinking-type summaries and user-agent version tokens.
  It is not a complete OAuth body or a requirement to copy every observed field.
* The task's accompanying reference description confirms `authorization` was
  redacted. The reference's header-name lists themselves omit both authorization
  and x-api-key, so those lists alone cannot prove the auth value or its absence.

## Field-by-field comparison

| Field | Dummy-key native host capture | OAuth reference | Gateway action |
|---|---|---|---|
| System order/count | All seven: three independent text blocks, billing first, identity second, main/subagent instructions third | 140 requests with two blocks, 128 with three, three with none | Validate the first two blocks; preserve the rest. Never concatenate, prepend, move, or translate them. |
| Billing block | Exactly `{type: "text", text: ...}`; line `x-anthropic-billing-header: cc_version=2.1.291.<three lowercase hex digits>; cc_entrypoint=sdk-cli;`; subagent adds ` cc_is_subagent=true;` | First 48 chars start `x-anthropic-billing-header: cc_version=…` in 268 requests; three have no system | Preserve native text. Pin the measured version, entrypoint, structure and suffix grammar; allow only the dynamic three-hex prompt digest to vary. The truncated reference does not reveal its trailing fields. |
| Identity block | Exactly `{type: "text", text: "You are a Claude agent, built on Anthropic's Claude Agent SDK.", cache_control: {type: "ephemeral"}}` | SDK identity's first 48 chars in 235; CLI identity's first 48 chars in 33; none in three | Match the **complete** measured SDK identity text and block/cache structure at index 1. A substring or another entrypoint's identity is not proof. Do not manufacture the CLI identity as an alternate. |
| `metadata.user_id` | Native nonempty JSON-encoded string in every fixture: private-config random device ID, empty account UUID, synthetic native session UUID | `user_id` key in all 271, no values provided | Require a native nonempty string; preserve it exactly. Never synthesize or replace it with a Claustrum account ID/token. The actual OAuth user_id values cannot be compared because the reference redacts them. |
| `anthropic-beta` | All seven: `claude-code-20250219,interleaved-thinking-2025-05-14,thinking-token-count-2026-05-13,context-management-2025-06-27,prompt-caching-scope-2026-01-05,thinking-display-updates-2026-08-18` | Every listed beta variant contains `oauth-2025-04-20`; many other feature-specific tokens vary | Stable union of all native tokens plus `oauth-2025-04-20` for OAuth. The native interleaved-thinking token is already present. Preserve thinking-binding additions. Do not copy an OAuth reference's full feature list. |
| Auth headers | Exact host dummy in `x-api-key`; no `authorization` | Signed-in authorization confirmed by supplied description, value redacted | Registered OAuth only: remove all client auth, attach exactly one gateway-owned Bearer authorization. Never send the dummy or both auth kinds. |
| Header names | Native accept/content-type/user-agent, session/stainless headers, dangerous-direct-browser-access, version, x-app, compression/framing; extra x-api-key and x-ck-instance. Subagent adds agent-id | Same corresponding native names; subagent/parent-agent headers vary | Strip x-ck-instance and hop-by-hop/framing headers; recompute Host/length in the proxy. Preserve native feature, session/agent, content and stainless headers. No evidence calls for fabricating a parent-agent header. |
| `anthropic-version`, `x-app` | `2023-06-01`, `cli` in all seven | Names present; values not retained in reference | Existing design-supported version check and one `x-app: cli` for registered OAuth; not evidence for changing the native body. |
| User-agent | `claude-cli/2.1.291 (external, sdk-cli)` | Version tokens for 2.1.282/287/291, no full suffix | Preserve actual pinned native value, never replace it with Broca's version/suffix. |
| Thinking | All seven: `{budget_tokens: 31999, type: "enabled", display: "updates"}` for Sonnet 4.5 | 242 adaptive, 24 disabled, five absent; no budget/display values | Model/feature difference, **not** an auth conversion. Preserve thinking type/budget/display and any signed blocks; do not force adaptive or disabled. |
| Stream | `true` in all seven | `true` in 268, absent in three | Preserve native mode. |
| Top-level keys | `context_management`, `max_tokens`, `messages`, `metadata`, `model`, `stream`, `system`, `thinking`, `tools` | Common sets additionally include `output_config`; some include `safeguards`; three small requests have only max_tokens/messages/metadata/model | Preserve native model/feature contract; do not invent output_config, safeguards, tools, or generation settings merely to match another model's key set. |

No title/side request was emitted by this host lane during the measured turns.
The reference does contain three system-less small requests; the summaries do not
identify them as title requests. They are **not** evidence for admitting a native
OAuth body without the verified prefix. If a registered Messages side request
without that prefix appears later, it must fail closed, not gain an invented one.

## Existing outbound cache consolidation

The native identity marker is not an immutable auth identity field. The existing
core `guidance::consolidate_system_anchor` moves the system cache marker to the
last block before registered outbound validation, for both signed-in operator and
module-owned traffic. The operator's observed accepted subscription requests
already use this consolidation. `request-01-consolidated.json` is a **derived**
expectation, not another native capture: it preserves billing and identity text
and order, while moving the identity marker to the last system block. A unit test
compares it against the actual Rust consolidation function. No proxy/guidance
code was changed.

Accordingly, the validator admits exactly two identity structures: the captured
text block with `{type: "ephemeral"}` cache_control, or that same text block with
cache_control absent after consolidation. A null marker, different marker type,
TTL, other extra keys, different text, or different position is still refused.
This recognition does not add a marker or change the body in the auth adapter.

## Admission policy

The measured dummy-key lane supplies the required native billing/SDK identity
prefix and its own `metadata.user_id` honestly. There is no observed missing-body
field to repair. Its proven OAuth adaptations are headers only. Core's existing
registered header assembler already strips auth/hop-by-hop headers, sets the
owned credential, checks the version, and unions the OAuth beta without erasing
native feature tokens; the fixture tests exercise that assembler directly.

`VerifiedNativeShape` reads the exact outbound body, admits only the measured
prefix structure/version/SDK identity (with either of the two cache-marker
placements above) and nonempty native user_id, and never
serializes a replacement. Duplicate or extra fields in a leading block are not
an exact structure. Unregistered traffic bypasses the validator completely;
API-key accounts do not require an OAuth identity. Unknown native prefixes remain
503 refusals (`unverified_native_shape` in the credential reason mapping).
Cross-account replay remains refused by the separate replay gate: these fixtures
do not authorize replaying signed thinking on another account.

This completes the billing/identity order, metadata presence, and native-header
measurements for this pinned host entrypoint,
not the separate real-provider, quota-routing, renewal, or failure-mapping gates.
A new CLI version, identity, billing entrypoint, or block structure requires fresh
privacy-safe fixtures before expanding the acceptance policy.
