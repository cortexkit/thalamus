# thalamus

Magic Context for harnesses we do not own. A local, subc-supervised module that
manages conversation context and prompt-cache stability for AI coding harnesses
(Claude Code first, Codex later), giving their users the same compartment-based
context management our own harness gets, without modifying the harness.

It runs as a loopback gateway the harness talks to instead of the provider
directly: it reads each outbound conversation, applies Magic Context's complete
returned message array, plans bounded prompt-cache anchors, and relays the result
to the provider. When the transform is unavailable it forwards
the conversation unchanged, so the harness never stalls.

See [docs/charter.md](docs/charter.md) for the full design and its frozen inputs.

## Shape

A standalone cargo workspace, subc module per the 2-crate template:

- **`thalamus-core`**: pure logic, no subc dependency. The byte-honest gateway
  spine (loopback HTTP listener → verbatim relay over TLS → streamed SSE
  passthrough), the request/response capture seam, durable failure-state
  reporting, conversation-identity extraction, durable message identity, and the
  transform-or-current-raw decision. Unit-testable in isolation.
- **`thalamus-module`**: the subc wire binary `ck-thalamus`. HELLO-registers a
  ManagementSurface exposing `proxy.status` and `session.resolve`, launches the gateway listener, opens
  its managed MID/lineage store from the daemon-delivered storage descriptor under
  a single-writer lease, and is spawned + supervised by a real `ck-subc` daemon.

## How Claude Code reaches the gateway

Claude Code honors `ANTHROPIC_BASE_URL`. Point it at the gateway's loopback
listener:

```
ANTHROPIC_BASE_URL=http://127.0.0.1:8378 claude
```

The gateway relays each conversation to `api.anthropic.com` and streams the SSE
response back unchanged, preserving the provider's own auth and prompt-cache
behavior. (Verified live against Claude Code: plain-HTTP localhost, Bearer OAuth
auth passed through untouched, SSE streamed intact.)

## What it manages

- **Context compaction.** Magic Context returns the complete canonical message array
  on every healthy pass. Thalamus renders that array through the shared Anthropic
  encoder, while preserving the request's non-message top-level bytes. This supports
  folds, durable tags, tail reclaim, and queued reductions without a second mutation path.
- **Prompt-cache stability.** Message identities are kept stable turn-over-turn so
  the provider's prompt cache keeps hitting (continuation turns stay ~99% cached),
  which is where most of the cost and latency savings come from.
- **Never-stall degrade.** If the transform is down or a response fails an
  integrity check, the current raw conversation is relayed with non-reduction
  guidance. Transformed requests are never cached or replayed because their bytes
  depend on durable Magic Context state. The harness keeps running; correctness is
  never traded for a fold.
- **Session lineage.** Parent sessions, subagents, and post-`/clear` restarts are
  tracked as separate conversations so one never overwrites another's compaction
  history.
- **Agent-directed reduction.** When the exact authorized `ctx_reduce` tool is present
  on a request, full guidance, tags, tail reclaim, and response interception activate
  together after one untagged transition pass. Completed calls are read from the
  response stream and queued asynchronously under the exact conversation lineage.
  Magic Context owns range parsing, command idempotency, newest-20 protection, and
  application on a later eligible producer pass.

## Development

Before implementing a contribution, open an issue and obtain an explicit
maintainer go-ahead. See [CONTRIBUTING.md](CONTRIBUTING.md).

```
cargo test --locked --workspace --lib --bins
cargo clippy --locked --workspace --all-targets -- -D warnings
```

The daemon integration tests build a real `ck-subc` and bind loopback ports.
Set `THALAMUS_SUBCONSCIOUS_ROOT` to a clean, isolated subconscious checkout at the
exact revision in `Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`. Then run the integration gate with
[cargo-nextest](https://nexte.st/), including the ignored daemon tests:

```
cargo nextest run --locked --workspace -E 'kind(test)' --run-ignored=all
```

It is hermetic: a loopback mock stands in for `api.anthropic.com` (no network, no
TLS, no real Claude Code). The live real-CC drive is verified separately.

Library dependencies resolve through the committed `Cargo.lock`. A floating
sibling checkout is not a substitute for the pinned daemon fixture above.
