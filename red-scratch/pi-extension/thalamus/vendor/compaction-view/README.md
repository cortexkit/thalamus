# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The Pi extension
uses it to clean a model reply's text (`clean_reply`). The extension's tests also check
that the plans the module sends list the same parts and rides as the vendored library
(`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.3.0 as published on crates.io (from
  `cortexkit/commons` commit `9dcc50bafef05d32eb5944288f3853900a5f9fc4`), built from the
  published crate's own source and `Cargo.lock`. This vendored Wasm build uses
  `cortexkit-compaction-view` 0.7.0; `PLAN_VERSION` is 5, with version 4 replay. The runner's Rust library
  version is pinned independently in the workspace manifest.
- Check: all 264 of view library 0.7.0's vectors (`vectors/cases.json`, sha256
  `459e591138b296a30f9ba68b54be39328e13bbe661c59c89a0412ec400c67726`, as listed in the
  crate's `vectors/SHA256SUMS`) pass through this build.
- `compaction_view.wasm`: sha256 `dd9b9b7df701596a7b099f3d288e50dfcbbb0fe18ab868abaf18fc52298b9961`,
  built on Linux with rustc 1.100.0. The build remaps local source paths to stable
  prefixes before producing the Wasm file.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged since 0.1.1, sha256
  `8153c52bb1343df08d5e59a9723f9cee45bb9c161ef6c7087722a0d8fd495855`.

To rebuild, with the `wasm32-unknown-unknown` target installed, unpack the published
crate in a scratch directory:

```
CARGO_HOME=${CARGO_HOME:-$HOME/.cargo}
WORK=$(mktemp -d)
cd "$WORK"
URL=https://static.crates.io/crates/cortexkit-compaction-view-wasm
curl -fsSLo view.crate "$URL/cortexkit-compaction-view-wasm-0.3.0.crate"
tar -xzf view.crate
cd cortexkit-compaction-view-wasm-0.3.0
RUSTFLAGS="--remap-path-prefix=$CARGO_HOME=/cargo --remap-path-prefix=$WORK=/repo" \
  CARGO_TARGET_DIR="$WORK/target" cargo build --locked --release --target wasm32-unknown-unknown
cp "$WORK/target/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm" compaction_view.wasm
cp js/index.mjs index.mjs
```

The crate's `node --test js/vectors.test.mjs` runs every rendering vector through the
loader. For the test, put the rebuilt Wasm in `js/compaction_view.wasm` and place the
published `cortexkit-compaction-view` 0.7.0 source in a sibling directory named
`cortexkit-compaction-view`. Keep the OpenCode 2 plugin's vendored copy
(`opencode2-plugin/thalamus/vendor/compaction-view/`) in sync.
