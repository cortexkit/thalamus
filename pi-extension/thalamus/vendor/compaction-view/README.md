# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The Pi extension
uses it to clean a model reply's text (`clean_reply`). The extension's tests also check
that the plans the module sends list the same parts and rides as the vendored library
(`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.2.2 as published on crates.io (from
  `cortexkit/commons` commit `c9fc6a18635008329fd8e2b15c3fabdcbb346510`), built from the
  published crate's own source and `Cargo.lock`. This vendored Wasm build uses
  `cortexkit-compaction-view` 0.6.0; `PLAN_VERSION` remains 4. The runner's Rust library
  version is pinned independently in the workspace manifest.
- Check: all 243 of view library 0.6.0's vectors (`vectors/cases.json`, sha256
  `243a3c2656219898382cdc09492dd4b0cc7fc4575281a1b7dd94549c11ee682f`, as listed in the
  crate's `vectors/SHA256SUMS`) pass through this build.
- `compaction_view.wasm`: sha256 `6a54c860f10cf378fef84460371f59e393720bd27377b2e84eb2bca50a5a92a0`,
  built on Linux with rustc 1.100.0. The build remaps local source paths to stable
  prefixes before producing the Wasm file.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged since 0.1.1, sha256
  `8153c52bb1343df08d5e59a9723f9cee45bb9c161ef6c7087722a0d8fd495855`.

To rebuild, with the `wasm32-unknown-unknown` target installed, from the published crate
as cargo unpacks it under its cargo home (`cargo fetch` of a project depending on
`cortexkit-compaction-view-wasm = "=0.2.2"`):

```
CARGO_HOME=${CARGO_HOME:-$HOME/.cargo}
CHECKOUT=$PWD # Run from the repository root.
cd "$CARGO_HOME"/registry/src/index.crates.io-*/cortexkit-compaction-view-wasm-0.2.2
RUSTFLAGS="--remap-path-prefix=$CARGO_HOME=/cargo --remap-path-prefix=$CHECKOUT=/repo" \
  CARGO_TARGET_DIR=/tmp/wasmbuild cargo build --locked --release --target wasm32-unknown-unknown
cp /tmp/wasmbuild/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm compaction_view.wasm
cp js/index.mjs index.mjs
```

The crate's `node --test js/vectors.test.mjs` runs every rendering vector through the
loader. For the test, put the rebuilt Wasm in `js/compaction_view.wasm` and place the
published `cortexkit-compaction-view` 0.6.0 source in a sibling directory named
`cortexkit-compaction-view`. Keep the OpenCode 2 plugin's vendored copy
(`opencode2-plugin/thalamus/vendor/compaction-view/`) in sync.
