# Native dummy-key Claude Code request fixtures

Recorded locally with `/opt/homebrew/bin/claude --version` reporting
**2.1.291 (Claude Code)**, using:

```sh
node probes/claude-code/record_credential_shape.mjs crates/thalamus-core/tests/fixtures/cc-credential
```

The recorder mirrors `thalamus-harness-claude/src/host.rs`'s argv and complete
environment allowlist. It starts stream-json stdin/stdout with a native session
UUID, private empty HOME/config/TMPDIR/project, only a private copy of our Thalamus
mod, `--setting-sources=` (no user, project or local settings), strict MCP config,
disabled bundled skills and built-in
plugins, and the host's exact dummy key. The model is `claude-sonnet-4-5`.
The provider and the probe echo MCP server listen on random loopback ports; neither
operator `~/.claude`, a real credential, upstream quota, nor the production gateway
on 8378 is used. Tool permissions allow only the synthetic Bash, Agent and echo
MCP calls. The child process group and scratch directory are removed on exit.

## Coverage

| File | Native request |
|---|---|
| `request-01.json` | Main turn: `SYNTHETIC_MAIN: say hello.` |
| `request-02.json` | Tool turn: `SYNTHETIC_TOOL: MARK_BASH<<printf synthetic-tool>>` |
| `request-03.json` | Main continuation containing the Bash result |
| `request-04.json` | Agent turn: `SYNTHETIC_AGENT: MARK_AGENT` |
| `request-05.json` | General-purpose subagent's initial synthetic echo task |
| `request-06.json` | Main continuation after launching the Agent |
| `request-07.json` | Subagent continuation containing its MCP echo result |

All seven requests had system blocks, native `metadata.user_id`, and `stream: true`.
No title/side request was emitted by this headless, nonessential-traffic-disabled
lane during these turns. This does not establish that every side request carries
the billing-then-SDK-identity prefix required for OAuth admission.

## Derived outbound expectation

`request-01-consolidated.json` is **derived**, not a native capture. It represents
request-01 after the existing core system-cache anchor consolidation removes the
identity's cache_control and retains the last system block's ephemeral marker.
`consolidated_fixture_matches_real_system_anchor_assembly` compares this fixture
against the real `guidance::consolidate_system_anchor` result, preserving billing
and identity text/order, metadata and thinking. This body change belongs to core's
existing cache planner, not the auth validator. Its provenance labels are outside
the request body.

## Privacy and fidelity

Fixtures contain only Claude Code's own system/tool prompts, the copied mod's
native prompt contributions, synthetic probe messages and synthetic tool results.
No source repository or operator message is offered to the child. The JSON body
is preserved as captured (parsed JSON, not a raw HTTP wire dump); in particular
billing/identity blocks, cache controls, thinking and the native metadata string
are not redacted, inserted or regenerated. `metadata.user_id` was produced by the
CLI in the empty private config: it has a new random device ID, an empty
`account_uuid`, and the actual synthetic session UUID. These local identifiers
are neither an operator identity nor subscription credentials. The reference
contains no metadata values, so it cannot establish account-value equivalence.

Ephemeral `host`, `content-length`, agent and parent-agent header values are
replaced with `<local-probe-value>`. Other captured headers include the dummy key,
not a secret. `recording.json` records the version, request count, launch argv
(with temporary paths/UUID normalized), and environment key names; it does not
record the environment's values.

The fixtures are a native-prefix compatibility gate, not a real Anthropic
acceptance test, a complete CLI-version matrix, or permission for cross-account
thinking replay. `VerifiedNativeShape` leaves replay fail-closed. A CLI upgrade or
another entrypoint must be measured before broadening its billing/identity policy.
