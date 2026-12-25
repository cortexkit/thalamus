# OpenCode converted-chat import, v2

These request and reply pairs were captured from Thalamus's management handlers
with a synthetic OpenCode 2 store. `import.list_sources` lists both chats as
supported based on their stable OpenCode 1 writer versions. The first chat has
the newer text-part `native` shape; the second has the older `state` shape.
`import.install` checks the second chat's stored history and refuses it as
`unsupported` with detail code `unproven_version`.

`import_record_converted_samples_v2` checks these files against the handler
output, with only the temporary database path replaced. Run
`sha256sum -c SHA256SUMS` from this directory to verify the recorded files.
The [v1 listing samples](../thalamus-import-converted-v1/) are historical: listing
used to check the stored history and refuse the second chat itself.
