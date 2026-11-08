# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte. The extension's tests also check, through it, that the
plans the module sends list the same parts and rides the library plans (`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.1.1 from `cortexkit/commons` commit
  `e2bf7368c6779c238d95793d81020f557e86e94b` (the commit tagged
  `cortexkit-compaction-view-wasm-v0.1.1` and `cortexkit-compaction-view-v0.2.0`), built
  there with that checkout's `Cargo.lock`. It builds on `cortexkit-compaction-view` 0.2.0,
  the version the module's `Cargo.toml` pins. 0.2.0 takes compaction 0.3.0, whose ride
  forms gain `turn_system_cleared`, and adds the `cleared_ride` function: how a ride
  delivered in a given form renders on the session's current route (a cleared ride
  renders cleared on a route that clears it at the next user message and is left out on
  any other; every other form renders as before). It changes no `PLAN_VERSION` (3), no
  earlier rendering test vector (input views with the exact request bytes each must
  render) and no pinned rendering checksum: run through this build and the previous one
  (sha256 `b72a462cfa1ceccd66e442f57c34a3c8609d8f268593745aff2b58465df40899`), the
  library's 107 earlier vectors give byte-identical answers, and this build answers all
  110 of its vectors as listed.
- `compaction_view.wasm`: sha256 `9a986a9746bb831d467809c794fb12ffa1a7a1b6a992b24d3f6692ab3745d2e1`,
  built on the Linux build server with rustc 1.99.0. The module embeds the source
  paths of the crates it takes from crates.io, under the build's cargo home (there
  `/motor-home/cargo`), so a build with another cargo home gives other bytes. The same
  steps at the previous source commit (`b52b6aa37351eec9fb439884fd8e192813d4be59`)
  still give the previous build's bytes (sha256
  `b72a462cfa1ceccd66e442f57c34a3c8609d8f268593745aff2b58465df40899`), so the build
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
