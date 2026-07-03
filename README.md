# ai-proxy

Magic Context for harnesses we do not own. A local MITM proxy, run as a
subc-supervised module, that intercepts a dumb harness's provider requests
(Claude Code first, Codex later), applies MC's compaction transform to the
conversation prefix, and forwards the rewritten request — giving CC/Codex users
the same compartment-based context management our owned harness gets, without
touching the harness binary.

See [docs/charter.md](docs/charter.md) for the full design and its frozen inputs.

## Shape

A standalone cargo workspace, subc module per the 2-crate template:

- **`aiproxy-core`** — pure logic, no subc dependency: the byte-honest proxy spine
  (loopback HTTP listener → verbatim forward over TLS → streamed SSE passthrough),
  the request/response capture seam, durable failure-state reporting, wire-request
  → compaction-identity extraction, the transform boundary, and the last-known-good
  store + degrade decision. Unit-testable in isolation.
- **`aiproxy-module`** — the subc wire binary: HELLO-registers a ManagementSurface
  exposing `proxy.status`, launches the proxy listener, opens its managed LKG store
  from the daemon-delivered storage descriptor under a single-writer lease, and is
  spawned + supervised by a real `subc-core` daemon.

## How Claude Code reaches the proxy

Claude Code honors `ANTHROPIC_BASE_URL`. Point it at the proxy's loopback listener:

```
ANTHROPIC_BASE_URL=http://127.0.0.1:8377 claude
```

The proxy captures each request/response verbatim, forwards to
`api.anthropic.com`, and streams the SSE response back unchanged. (Verified live
against Claude Code 2.1.187: plain-HTTP localhost, Bearer OAuth auth, SSE
streamed intact.)

## Phasing

- **P0 wire-tap spine** (this milestone): transparent byte-verbatim proxy,
  request/response capture to disk, session mapping, subc registration +
  supervision. Exit gate: a real Claude Code session runs THROUGH the proxy
  indistinguishably, captures on disk.
- **P1 replay + LKG** (done): the transform boundary seam, a full-request-identity
  last-known-good store in managed sqlite, and the degrade decision — replay an
  exact match when the transform is down, else pass through raw, never fail-open,
  never a wrong array. See [docs/p1-lkg-design.md](docs/p1-lkg-design.md).
- **P2 transform integration**: decode the prefix via the MC codec, route to MC's
  transform over subc, splice, forward. Cache-stability proven with a real CC
  session.
- **P3 restart persistence**: store-marker injection into CC's session store so a
  restarted session resumes compacted.
- **Codex leg**: after CC is green end-to-end (fail-closed chaining gate first).

## Development

```
cargo test                 # unit tests + hermetic byte-honest forward proof
cargo clippy --all-targets
```

The P0 exit-gate e2e (real `subc-core` supervising the module, real HTTP traffic
forwarded through it) is `#[ignore]` by default — it builds the sibling
`subc-core` and binds loopback ports:

```
cargo test -p aiproxy-module --test real_daemon_e2e -- --ignored --nocapture
```

It is hermetic: a loopback mock stands in for `api.anthropic.com` (no network,
no TLS, no real Claude Code). The live real-CC drive is verified separately.

Path dependencies expect the sibling `../subconscious` checkout
(`subc-protocol`, `subc-transport`, `subc-core`).
