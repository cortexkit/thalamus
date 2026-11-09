# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte. The extension's tests also check, through it, that the
plans the module sends list the same parts and rides the library plans (`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.1.1 from `cortexkit/commons` commit
  `f2c0ac65d33be30bd1a2cdc6440ebdc906df8d71` (the commit tagged
  `cortexkit-compaction-view-v0.2.1` and `cortexkit-role-compaction-v0.3.3`; the wasm
  crate itself is unchanged since its 0.1.1 tag), built there with that checkout's
  `Cargo.lock`. It builds on `cortexkit-compaction-view` 0.2.1. The module's
  `Cargo.toml` pins 0.2.2, which differs from 0.2.1 only in `rules::defaults` (Fable
  5.2, Mythos 5.1 and Mythos 5.2 declare `signed_parts: bound`). The extension never
  reads those rules, so this build is not rebuilt for it. 0.2.1 takes compaction 0.3.3, whose entries may carry an optional
  `speaks_for` (whose words a relayed message carries), outside every checksum; the
  library itself adds nothing. It changes no `PLAN_VERSION` (3), no rendering test
  vector (input views with the exact request bytes each must render) and no pinned
  rendering checksum: run through this build and the previous one (sha256
  `9a986a9746bb831d467809c794fb12ffa1a7a1b6a992b24d3f6692ab3745d2e1`), all 110 of the
  library's vectors give byte-identical answers, and this build answers all 110 as listed.
- `compaction_view.wasm`: sha256 `06cd2093a303d43f1c8e90883e9a2bea4d27f06de0dc302338cc25b7f85369c3`,
  built on the Linux build server with rustc 1.99.0. The module embeds the source
  paths of the crates it takes from crates.io, under the build's cargo home (there
  `/motor-home/cargo`), so a build with another cargo home gives other bytes. The same
  steps at the previous source commit (`e2bf7368c6779c238d95793d81020f557e86e94b`)
  still give the previous build's bytes (sha256
  `9a986a9746bb831d467809c794fb12ffa1a7a1b6a992b24d3f6692ab3745d2e1`), so the build
  environment is unchanged.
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
Move both files and this note together with the module's pin, and keep the OpenCode 2
plugin's copy (`opencode2-plugin/thalamus/vendor/compaction-view/`) the same.
