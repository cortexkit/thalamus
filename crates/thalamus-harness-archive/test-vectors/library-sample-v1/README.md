# Library sample v1

Two sealed archives that Model Runner's storage library wrote itself, one plain and one encrypted,
and `manifest.json`, which says what a reader must find in them. All content is made up, the keys
too. Its example wrote the folder, at revision `a2eae3e24`:

```text
cargo run -p broca-session-store --example sealed-archive -- write <folder>
```

The library's paths are too long for some systems' checkouts, so each archive is one file here,
`plain.json` and `encrypted.json`: every file's path with its bytes in base64.

The test `archives_that_the_librarys_example_wrote_are_read_whole` reads both with this crate's
reader. For the other direction, `a_folder_is_written_for_the_librarys_own_check` writes the recorded
chats of `neutral-samples-v1` in the same form into `$THALAMUS_SEALED_SAMPLE_DIR/library-check`, and
the example's `check <folder>` compares them.

`SHA256SUMS` covers every other file. The set never changes in place; a new one is a new version
beside it.
