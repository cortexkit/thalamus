# OpenCode converted-chat import listing, v1

This `import.list_sources` request and reply were captured from Thalamus's
management handlers with a synthetic OpenCode 2 store. The first chat has a
stable OpenCode 1 writer version and uses the newer `native` part shape. The
second has the older text-part `state` shape and is refused as `unproven_version`.
Both report their original writer version.

`import_record_converted_listing_samples_v1` checks these files against the
handler output, with only the temporary database path replaced. Run
`sha256sum -c SHA256SUMS` from this directory to verify the recorded files.
