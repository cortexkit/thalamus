# thalamus

> [!WARNING]
> **Alpha.** Third-Party Harnesses is part of the CortexKit alpha, which is open to everybody.
> It works, but expect rough edges and changes between versions.

Thalamus, which CortexKit's apps call Third-Party Harnesses, runs agent sessions inside
coding harnesses that CortexKit does not own: OpenCode 2, Pi, Claude Code and Antigravity.
It serves them to CortexKit as an llm-runner, with Magic Context managing their context
through the compaction contract. One binary, `ck-thalamus-harness`, runs under the
subconscious daemon as one module, `thalamus-harness`, which hosts the sessions of all four.

## Install

It comes with CortexKit. On macOS and Linux:

```sh
curl -fsSL https://cortexkit.io/install | bash
```

On Windows, in PowerShell:

```powershell
irm https://cortexkit.io/install/win | iex
```

## Build and test

You need a stable Rust toolchain. For the plugin and extension tests, use Node 24 as CI
does, or Node 22.19+ in the 22.x series.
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

The daemon starts the module with `--subc <connection file>`. Operators run the binary
directly for [administrative commands](docs/module-surface.md#1-command-line), some of
which contact the running module. The integration tests that start a real daemon need a
`cortexkit/subconscious` checkout at the commit in `Cargo.toml`'s
`[workspace.metadata.subc-test-daemon]`:

```sh
THALAMUS_SUBCONSCIOUS_ROOT=/path/to/subconscious \
  cargo nextest run --locked -p thalamus-harness-module --test real_daemon_e2e --run-ignored=all
```

[STRUCTURE.md](STRUCTURE.md#gates) summarizes the landing gates. The step names in
[the CI workflow](.github/workflows/ci.yml) list the checks CI runs.

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md): the modules, one turn's flow, compaction, storage and lifecycle.
- [STRUCTURE.md](STRUCTURE.md): where things are, where new code goes, and the gates.
- [docs/module-surface.md](docs/module-surface.md): command line, configuration, management operations and health.
- [docs/harness-llm-runner.md](docs/harness-llm-runner.md): the `llm-runner/v1` surface by harness.
- [docs/harness-session-events.md](docs/harness-session-events.md): the session events the module publishes.
- [docs/delivery-receipt-contract.md](docs/delivery-receipt-contract.md): delivery receipts and their states.
- [docs/data-model.md](docs/data-model.md): the store, its migration chains and the rollback floor.
- [docs/deploy-and-rollback.md](docs/deploy-and-rollback.md): placing a new build and putting the previous one back.
- [CONTRIBUTING.md](CONTRIBUTING.md): how to propose and commit a change.
- [SECURITY.md](SECURITY.md): private reporting and the local threat model.

## License

Thalamus is available under the [MIT License](LICENSE).
