# Compaction view library (WebAssembly build)

Magic Context's compaction view library, built for JavaScript runners. The plugin uses it
where it computes contract values itself, today the cleaning of a model reply's text
(`clean_reply`), so its rendering matches the module's and the provider's byte for byte.

- Source: `cortexkit/magic-context`, commit `26dcdc5fb3f43f15e77869e7845b2ed8d7c849a8`,
  crate `cortexkit-compaction-view-wasm` (the same commit the module's `Cargo.toml` pins).
- `compaction_view.wasm`: sha256 `953a6ec66e529456fd22c7963ae6fa2c88e4ed8800ae5bfc4e1b6321747638fe`.
- `index.mjs`: the crate's own loader (`js/index.mjs`), unchanged, sha256
  `8b990e4a4a0acf8822d0778444e562db8b74adf9874e5fc9b9060918b5fe0d9b`.

To rebuild, at the pinned commit of a magic-context checkout, with the
`wasm32-unknown-unknown` target installed:

```
cargo build --release --target wasm32-unknown-unknown -p cortexkit-compaction-view-wasm
cp target/wasm32-unknown-unknown/release/cortexkit_compaction_view_wasm.wasm compaction_view.wasm
```

That commit's lockfile is out of date for this crate, so the build runs without
`--locked`. Move both files and this note together with the module's pin.
