# Compaction view library (WebAssembly build)

The compaction contract's view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte. The extension's tests also check, through it, that the
plans the module sends list the same parts and rides the library plans (`plan_at`).

- Source: `cortexkit-compaction-view-wasm` 0.1.0 from `cortexkit/commons` commit
  `cbba1da27bf632a40ce76e11c48648e3bd08e561` (the commit tagged
  `cortexkit-compaction-view-v0.1.6`), built there with that checkout's `Cargo.lock`. It
  builds on `cortexkit-compaction-view` 0.1.6, the version the module's `Cargo.toml`
  pins. 0.1.6 refuses, in `plan`, `plan_at` and `plan_with`, a view that removes the
  turn the request ends on (the compaction contract's rule PR6). It leaves
  `PLAN_VERSION` (3), every earlier rendering test vector in the library (input views
  with the exact request bytes each must render) and the pinned rendering checksums
  unchanged, so a view that keeps that turn renders the same bytes as before.
- `compaction_view.wasm`: sha256 `585143813ae82200997b52e95e783ef9245103aaac0c4403329cbed6b9ef9b37`,
  built on the Linux build server with rustc 1.99.0. The module embeds the source
  paths of the crates it takes from crates.io, under the build's cargo home (there
  `/motor-home/cargo`), so a build with another cargo home gives other bytes. The same
  steps at the previous source commit (`30b91ad2444ba2983d4ea3d727df21bb52745956`)
  still give the previous build's bytes (sha256
  `038a1d46687da6c300746a5d6c41e413e31d646c493f05aa647ccc1674f8f6fd`), so the build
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
