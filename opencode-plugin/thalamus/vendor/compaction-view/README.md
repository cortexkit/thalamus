# Compaction view library (WebAssembly build)

Magic Context's compaction view library, built for JavaScript runners. The plugin uses it
to clean a model reply's text (`clean_reply`), so its rendering matches the module's and
the provider's byte for byte.

- Source: `cortexkit/magic-context`, commit `683e04c25cb6200b05e394aa27721be95d56320a`,
  crate `cortexkit-compaction-view-wasm` (the same commit the module's `Cargo.toml` pins).
- `compaction_view.wasm`: sha256 `a15733c42680b69c2f5f7cda950b0c31f6feb90f50405dc48c9544062e0934ed`.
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
