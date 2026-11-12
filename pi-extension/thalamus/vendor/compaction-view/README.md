# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte. The extension's tests also check, through it, that the
plans the module sends list the same parts and rides the library plans (`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.2.0 as published on crates.io (from
  `cortexkit/commons` commit `4b04a9fd`), built from the published crate's own source and
  `Cargo.lock`. It builds on `cortexkit-compaction-view` 0.4.0, the version the module's
  `Cargo.toml` pins. 0.4.0 changes reply cleaning (the library's `PLAN_VERSION` 4):
  `clean_reply` no longer leaves a doubled space, or a space before closing punctuation,
  where it removes a tag from the middle of a reply. Plans render as before. The extension
  only ever cleans by the current rule; the earlier rule (`clean_reply_for_plan` with
  version 3) is for the module, which uses it to recognise a reply it stored a digest for
  under that rule.
- Check: all 242 of view library 0.4.0's vectors (`vectors/cases.json`, sha256
  `416ff553322e31b2a6cc1321fec85c876f2efd5561556477e73a2f36fa84faa7`, the sum the crate's
  `vectors/SHA256SUMS` lists) answer as listed through this build. Of the 139 that the
  build this one replaced can also answer (0.1.2, sha256
  `8801071ebfd1063a7cfd713d84aa4f0f54d8fedadeeac39324c8cc7f430ccba6`; it has no
  `clean_reply_for_plan`, so those 103 cases are left out), 123 give byte-identical raw
  answers through both; the
  16 that differ are the library's version number and 15 reply-cleaning cases, which is
  the change above and nothing else.
- `compaction_view.wasm`: sha256 `f915af3dcd3e246353cd86dc3288fb89a6f57ef61daa6ddd2d6fd128ef7d2e75`,
  built on the Linux build server with rustc 1.99.0. The module embeds the source paths
  of the crates it builds from, under the build's cargo home (there `/motor-home/cargo`),
  so a build with another cargo home gives other bytes.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged since 0.1.1, sha256
  `8153c52bb1343df08d5e59a9723f9cee45bb9c161ef6c7087722a0d8fd495855`.

To rebuild, with the `wasm32-unknown-unknown` target installed, from the published crate
as cargo unpacks it under its cargo home (`cargo fetch` of a project depending on
`cortexkit-compaction-view-wasm = "=0.2.0"`):

```
cd $CARGO_HOME/registry/src/index.crates.io-*/cortexkit-compaction-view-wasm-0.2.0
CARGO_TARGET_DIR=/tmp/wasmbuild cargo build --locked --release --target wasm32-unknown-unknown
cp /tmp/wasmbuild/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm compaction_view.wasm
cp js/index.mjs index.mjs
```

The crate's `js/vectors.test.mjs` runs every rendering vector through the loader.
Move both files and this note together with the module's pin, and keep the OpenCode 2
plugin's copy (`opencode2-plugin/thalamus/vendor/compaction-view/`) the same.
