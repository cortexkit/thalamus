# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte. The extension's tests also check, through it, that the
plans the module sends list the same parts and rides the library plans (`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.1.0 from `cortexkit/commons` commit
  `b52b6aa37351eec9fb439884fd8e192813d4be59` (the commit tagged
  `cortexkit-compaction-view-v0.1.8`), built there with that checkout's `Cargo.lock`. It
  builds on `cortexkit-compaction-view` 0.1.8, the version the module's `Cargo.toml`
  pins. 0.1.7 extended the final-turn rule (the compaction contract's PR6) to the
  newest non-system entry when the transcript ends on a system entry; 0.1.8 adds the
  view-aware `plan_view` operation, which honours a view's `new_signed: "strip"`.
  Neither changes `PLAN_VERSION` (3), any earlier rendering test vector in the library
  (input views with the exact request bytes each must render) or the pinned rendering
  checksums, so a view either library accepts renders the same bytes as before. The
  WebAssembly adapter itself is unchanged.
- `compaction_view.wasm`: sha256 `b72a462cfa1ceccd66e442f57c34a3c8609d8f268593745aff2b58465df40899`,
  built on the Linux build server with rustc 1.99.0. The module embeds the source
  paths of the crates it takes from crates.io, under the build's cargo home (there
  `/motor-home/cargo`), so a build with another cargo home gives other bytes. The same
  steps at the previous source commit (`cbba1da27bf632a40ce76e11c48648e3bd08e561`)
  still give the previous build's bytes (sha256
  `585143813ae82200997b52e95e783ef9245103aaac0c4403329cbed6b9ef9b37`), so the build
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
