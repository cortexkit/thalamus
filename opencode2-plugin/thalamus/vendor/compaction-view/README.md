# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The OpenCode 2 plugin uses it to
clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte.

- Source: `cortexkit-compaction-view-wasm` 0.1.0 from crates.io, published from
  `cortexkit/commons` commit `1f1a17bf050457932fe58dc390138ec4936f7738`. It builds on
  `cortexkit-compaction-view` 0.1.0, the same release the module's `Cargo.toml` pins.
- `compaction_view.wasm`: sha256 `af7f45004058a4542a7628a3d941903985ee6f91ac8371882d72eb7aaf22196b`.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged, sha256
  `8153c52bb1343df08d5e59a9723f9cee45bb9c161ef6c7087722a0d8fd495855`.

To rebuild, in a commons checkout at that commit, with the `wasm32-unknown-unknown`
target installed:

```
CARGO_TARGET_DIR=target cargo build --locked --release --target wasm32-unknown-unknown -p cortexkit-compaction-view-wasm
cp target/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm compaction_view.wasm
cp crates/cortexkit-compaction-view-wasm/js/index.mjs index.mjs
```

The crate's `build.sh` does the same and runs every rendering vector through the loader.
Move both files and this note together with the module's pin.
