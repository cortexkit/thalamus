# thalamus

Thalamus runs agent sessions inside coding harnesses that CortexKit does not own,
OpenCode 2 and Pi, and serves them to CortexKit as an llm-runner, with Magic Context
managing their context through the compaction contract. One binary,
`ck-thalamus-harness`, runs under the subconscious daemon as two modules:
`thalamus-harness` for OpenCode 2 sessions and `thalamus-pi` for Pi heads.

## Build and test

You need a stable Rust toolchain, and Node 22 for the plugin and extension tests.
Dependencies come from crates.io through the committed `Cargo.lock`, apart from one
Windows-only crate taken from the public `cortexkit/broca` repository at a pinned
commit. Pass `--locked` to every Cargo command that resolves dependencies, as CI does.

```sh
cargo build --locked -p thalamus-harness-module   # target/debug/ck-thalamus-harness
cargo test --locked --workspace --lib --bins --tests
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo fmt --all -- --check

npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
npm run --prefix pi-extension/thalamus typecheck
node --test pi-extension/thalamus/test/*.test.ts
npm ci --ignore-scripts --no-audit --no-fund --prefix opencode2-plugin/thalamus
npm run --prefix opencode2-plugin/thalamus typecheck
node --test opencode2-plugin/thalamus/test/*.test.ts
node --test claude-code-plugin/thalamus/test/*.test.mjs
```

The daemon starts the binary with `--subc <connection file>` (and `--pi-heads` for
`thalamus-pi`); it is not run by hand except for its offline commands. The
integration tests that start a real daemon need a `cortexkit/subconscious` checkout
at the commit in `Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`:

```sh
THALAMUS_SUBCONSCIOUS_ROOT=<subconscious checkout> \
  cargo nextest run --locked --workspace -E 'kind(test)' --run-ignored=all
```

The full gate, `scripts/gate.sh`, and every check CI runs are listed in
[docs/structure.md](docs/structure.md#gates).

## Documentation

- [docs/architecture.md](docs/architecture.md): the modules, one turn's flow, compaction, storage and lifecycle.
- [docs/structure.md](docs/structure.md): where things are, where new code goes, and the gates.
- [docs/module-surface.md](docs/module-surface.md): command line, configuration, management operations and health.
- [docs/harness-llm-runner.md](docs/harness-llm-runner.md): the `llm-runner/v1` surface each module serves.
- [docs/harness-session-events.md](docs/harness-session-events.md): the session events the modules publish.
- [docs/delivery-receipt-contract.md](docs/delivery-receipt-contract.md): delivery receipts and their states.
- [docs/data-model.md](docs/data-model.md): the store, its migration chains and the rollback floor.
- [docs/deploy-and-rollback.md](docs/deploy-and-rollback.md): placing a new build and putting the previous one back.
- [CONTRIBUTING.md](CONTRIBUTING.md): how to propose and commit a change.
- [SECURITY.md](SECURITY.md): private reporting and the local threat model.
