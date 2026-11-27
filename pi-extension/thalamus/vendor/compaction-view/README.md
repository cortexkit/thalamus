# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The Pi extension
uses it to clean a model reply's text (`clean_reply`). The extension's tests also check
that the plans the module sends list the same parts and rides as the vendored library
(`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.2.0 as published on crates.io (from
  `cortexkit/commons` commit `4b04a9fd`), built from the published crate's own source and
  `Cargo.lock`. This vendored Wasm build uses `cortexkit-compaction-view` 0.4.0. The
  runner's Rust library version is pinned independently in the workspace manifest.
  0.4.0 changes reply cleaning (the library's `PLAN_VERSION` 4):
  `clean_reply` no longer leaves a doubled space, or a space before closing punctuation,
  where it removes a tag from the middle of a reply. Plans render as before. The extension
  only ever cleans by the current rule; the earlier rule (`clean_reply_for_plan` with
  version 3) is for the module, which uses it to recognise a reply it stored a digest for
  under that rule.
- Check: all 242 of view library 0.4.0's vectors (`vectors/cases.json`, sha256
  `416ff553322e31b2a6cc1321fec85c876f2efd5561556477e73a2f36fa84faa7`, the sum the crate's
  `vectors/SHA256SUMS` lists) answer as listed through this build. The original
  Wasm 0.2.0 comparison with Wasm 0.1.2 (sha256
  `8801071ebfd1063a7cfd713d84aa4f0f54d8fedadeeac39324c8cc7f430ccba6`) found 123
  byte-identical raw answers among the 139 cases both builds could answer. The 16
  differences were the library version and 15 reply-cleaning cases. Wasm 0.1.2 lacks
  `clean_reply_for_plan`, so the comparison excluded those 103 cases.
- `compaction_view.wasm`: sha256 `6f2100aaef5068c8382abafd25546973fa5b8c782259569c43fb970dce275772`,
  built on Linux with rustc 1.100.0. The build remaps local source paths to stable
  prefixes before producing the Wasm file.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged since 0.1.1, sha256
  `8153c52bb1343df08d5e59a9723f9cee45bb9c161ef6c7087722a0d8fd495855`.

To rebuild, with the `wasm32-unknown-unknown` target installed, from the published crate
as cargo unpacks it under its cargo home (`cargo fetch` of a project depending on
`cortexkit-compaction-view-wasm = "=0.2.0"`):

```
CARGO_HOME=${CARGO_HOME:-$HOME/.cargo}
CHECKOUT=$PWD # Run from the repository root.
cd "$CARGO_HOME"/registry/src/index.crates.io-*/cortexkit-compaction-view-wasm-0.2.0
RUSTFLAGS="--remap-path-prefix=$CARGO_HOME=/cargo --remap-path-prefix=$CHECKOUT=/repo" \
  CARGO_TARGET_DIR=/tmp/wasmbuild cargo build --locked --release --target wasm32-unknown-unknown
cp /tmp/wasmbuild/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm compaction_view.wasm
cp js/index.mjs index.mjs
```

The crate's `node --test js/vectors.test.mjs` runs every rendering vector through the
loader. For the test, put the rebuilt Wasm in `js/compaction_view.wasm` and place the
published `cortexkit-compaction-view` 0.4.0 source in a sibling directory named
`cortexkit-compaction-view`. Keep the OpenCode 2 plugin's vendored copy
(`opencode2-plugin/thalamus/vendor/compaction-view/`) in sync.
