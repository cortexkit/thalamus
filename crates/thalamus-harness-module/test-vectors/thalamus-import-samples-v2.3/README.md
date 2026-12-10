# Thalamus import listing examples (v2.3)

These `import.list_sources` replies show the titles displayed by the import Chats step for OpenCode 2 and Pi. They cover a migrated title, fallback to the first user message, and truncation of a Unicode title. The other import operations are unchanged; their recorded examples remain in v2.2.

`import_record_listing_samples_v2_3` captures these request and reply pairs from the management handler using disposable sources. To record instead of checking the pinned bytes, set `THALAMUS_TEST_IMPORT_SAMPLES_V2_3_DIR` to an output directory. To verify the pinned recording, run `sha256sum -c SHA256SUMS` from `recorded/`.
