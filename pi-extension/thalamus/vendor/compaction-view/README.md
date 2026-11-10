# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte. The extension's tests also check, through it, that the
plans the module sends list the same parts and rides the library plans (`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.1.2 as published on crates.io (from
  `cortexkit/commons` commit `c12eb7f5`), built from the published crate's own source and
  `Cargo.lock`. It builds on `cortexkit-compaction-view` 0.3.0, the version the module's
  `Cargo.toml` pins. 0.3.0 adds the signed floor (compaction contract W3.5): `plan_view`,
  `plan_view_at`, `apply_with_rules` and `check_rules` take an optional `signed_floor`
  member, the message whose signed reasoning the runner leaves out of every request after
  a tool-set change. Without the member every function answers as before. The extension sends
  no floor through it: it renders the module's plans and cleans replies.
- Check: all 116 of view library 0.3.0's vectors (`vectors/cases.json`, sha256
  `87843250b3d58545ff5095b3e1e80c94abfdae48b6845a9011302bf883af2d53`) answer as listed
  through this build, and the 110 that carry no `signed_floor` give byte-identical raw
  answers through this build and the previous one (sha256
  `06cd2093a303d43f1c8e90883e9a2bea4d27f06de0dc302338cc25b7f85369c3`). `PLAN_VERSION`
  stays 3.
- `compaction_view.wasm`: sha256 `8801071ebfd1063a7cfd713d84aa4f0f54d8fedadeeac39324c8cc7f430ccba6`,
  built on the Linux build server with rustc 1.99.0. The module embeds the source paths
  of the crates it builds from, under the build's cargo home (there `/motor-home/cargo`),
  so a build with another cargo home gives other bytes. The previous build came from a
  commons checkout rather than the published crate: the published 0.1.1 built these same
  steps gives sha256 `cff85ad2dd2350930ec395c3bd12f7378b22dcaefce6b02a7c8f4505cdec9436`,
  not that build's bytes.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged since 0.1.1, sha256
  `8153c52bb1343df08d5e59a9723f9cee45bb9c161ef6c7087722a0d8fd495855`.

To rebuild, with the `wasm32-unknown-unknown` target installed, from the published crate
as cargo unpacks it under its cargo home (`cargo fetch` of a project depending on
`cortexkit-compaction-view-wasm = "=0.1.2"`):

```
cd $CARGO_HOME/registry/src/index.crates.io-*/cortexkit-compaction-view-wasm-0.1.2
CARGO_TARGET_DIR=/tmp/wasmbuild cargo build --locked --release --target wasm32-unknown-unknown
cp /tmp/wasmbuild/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm compaction_view.wasm
cp js/index.mjs index.mjs
```

The crate's `js/vectors.test.mjs` runs every rendering vector through the loader.
Move both files and this note together with the module's pin, and keep the OpenCode 2
plugin's copy (`opencode2-plugin/thalamus/vendor/compaction-view/`) the same.
