# thalamus

thalamus brings Magic Context, CortexKit's context manager, to coding harnesses
that CortexKit does not own. It ships two modules supervised by the subconscious
daemon (`ck-subc`). `ck-thalamus` is a loopback HTTP gateway that Claude Code
reaches through `ANTHROPIC_BASE_URL`. It replaces each managed conversation with
the message array Magic Context returns, plans prompt-cache markers, validates the
result and forwards it to Anthropic. When it cannot produce a managed request, it
refuses the turn with a retryable error instead of sending the harness's own array.
`ck-thalamus-harness` launches and drives OpenCode, Pi and headless Claude Code
sessions for the daemon. It records every message delivered into a session in a
durable receipt ledger and moves sessions between machines through the
`agent-data/v1` contract.

## Repository map

| Crate | Role |
|---|---|
| `thalamus-core` | Gateway library: listener, forwarding, capture, message identity and lineage, outbound validation, steer ledger and compaction-cut service. No subc dependency. |
| `thalamus-module` | `ck-thalamus`: daemon handshake, management surface, Magic Context transform client and gateway credential clients. |
| `thalamus-harness` | Harness adapter contract, process identity and the durable delivery-receipt ledger. |
| `thalamus-harness-module` | `ck-thalamus-harness`: supervised harness control, management operations, host bridges and the `agent-data/v1` participant. |
| `thalamus-harness-opencode` | OpenCode adapter: host process lifecycle and runners for the OpenCode 1 and OpenCode 2 lanes. |
| `thalamus-harness-pi` | Pi adapter: per-session RPC host, JSON-lines client and runner. |
| `thalamus-harness-claude` | Claude Code adapter: headless host, stream-json protocol, runner, transcript reader and MCP front. |
| `thalamus-test-procinfo` | Test-only helper that reads process owners for the real-daemon tests' orphan sweep. |

The JavaScript host bridges sit beside the crates: `opencode-plugin/thalamus`,
`pi-extension/thalamus` and `claude-plugin/thalamus`, the Claude Code plugin
that supplies the compaction and steer hooks. See [Architecture](docs/architecture.md)
for the data flow and the rules that hold it together.

## Build and test

Cargo resolves two dependencies, `broca-ck` and `broca-provider`, from the public
`cortexkit/broca` repository at an immutable commit. Everything else, including
`cortexkit-anthropic-policy`, comes from crates.io through
the committed `Cargo.lock`. Building and running the library and binary tests
needs only a stable Rust toolchain:

```sh
cargo build --locked -p thalamus-module -p thalamus-harness-module
cargo test --locked --workspace --lib --bins
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

The build produces `target/debug/ck-thalamus` and `target/debug/ck-thalamus-harness`.
Both are started by the daemon with `--subc <connection-file>`, not run by hand.
[`examples/subc.jsonc`](examples/subc.jsonc) is an example daemon entry for the
gateway, and the [module surface](docs/module-surface.md) lists what each module
serves.

The bridge unit tests need Node 22:

```sh
node pi-extension/thalamus/check.mjs
node --test pi-extension/thalamus/test/unit.test.mjs
node opencode-plugin/thalamus/check.mjs
node --test opencode-plugin/thalamus/test/*.test.mjs
```

The integration tests, including the `#[ignore]`d tests that start a real daemon,
run under [cargo-nextest](https://nexte.st/). They build `ck-subc` from a
subconscious checkout at the revision in `Cargo.toml`'s
`[workspace.metadata.subc-test-daemon]` table, named by `THALAMUS_SUBCONSCIOUS_ROOT`:

```sh
git clone https://github.com/cortexkit/subconscious ../subconscious
git -C ../subconscious checkout 81f6f4a22bf0b8c11fde1d0c79d03747442523b5
export THALAMUS_SUBCONSCIOUS_ROOT="$PWD/../subconscious"
cargo nextest run --locked --workspace -E 'kind(test)' --run-ignored=all
```

These tests are hermetic: a loopback mock stands in for `api.anthropic.com`, so
they need no network, TLS or real Claude Code. The daemon refuses to publish its
connection file under a directory another user can write to, so the data home
(`$XDG_DATA_HOME`, or `~/.local/share`) and its parents must not be group- or
world-writable. [CONTRIBUTING.md](CONTRIBUTING.md) lists the full gate.

## Documentation

- [docs/architecture.md](docs/architecture.md): both modules, a turn's flow and the rules that bite.
- [docs/module-surface.md](docs/module-surface.md): management operations, health, `proxy.status` and command-line flags.
- [docs/refusal-contract.md](docs/refusal-contract.md): what the gateway answers when it does not forward a turn.
- [docs/outbound-contract.md](docs/outbound-contract.md): the request shape the gateway guarantees to Anthropic.
- [docs/delivery-receipt-contract.md](docs/delivery-receipt-contract.md): harness delivery states and transitions.
- [docs/harness-llm-runner.md](docs/harness-llm-runner.md): the harness module's `llm-runner/v1` surface.
- [docs/agent-data.md](docs/agent-data.md): moving harness sessions between machines through `agent-data/v1`.
- [docs/data-model.md](docs/data-model.md): stores, migration chains and the rollback floor.
- [docs/deploy-and-rollback.md](docs/deploy-and-rollback.md), [docs/reading-proxy-status.md](docs/reading-proxy-status.md), [docs/captures-and-diagnostics.md](docs/captures-and-diagnostics.md): operator guides.
- [CONTRIBUTING.md](CONTRIBUTING.md): contribution workflow, the gate and where code goes.
- [SECURITY.md](SECURITY.md): private reporting and the local threat model.
