# OpenCode converted-chat import, v3

These request and reply pairs were captured from Thalamus's management handlers
with a synthetic OpenCode 2 store. `import.list_sources` lists both chats as
supported based on their stable OpenCode 1 writer versions, as in v2. The first
chat has the newer text-part `native` shape; the second has the older `state`
shape.

What changed from [v2](../thalamus-import-converted-v2/): an OpenCode 2 install
must now name a preparation (`prepare_id`).

- `opencode2-prepare.*`: `import.prepare` checks the second chat's stored
  history and refuses it as `unsupported` with detail code `unproven_version`.
  v2 recorded this refusal from `import.install`.
- `opencode2-install.*`: the same `import.install` request that v2 recorded,
  without `prepare_id`. It is now refused as `invalid_params` with detail field
  `prepare_id`, before the chat is read and before anything is written.

Why: an earlier Thalamus build that a rollback may return to finishes an
unfinished OpenCode 2 install without a preparation by checking only the
chat's OpenCode id. It can't finish an install made from a preparation.

`import_record_converted_samples_v3` checks these files against the handler
output, with only the temporary database path replaced. Run
`sha256sum -c SHA256SUMS` from this directory to verify the recorded files.
The v2 files are historical and no longer checked.
