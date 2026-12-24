# OpenCode converted-chat import, v4

These request and reply pairs were captured from Thalamus's management handlers
with a synthetic OpenCode 2 store that OpenCode converted from OpenCode 1.

What changed from [v3](../thalamus-import-converted-v3/): messages in the form
that OpenCode 2 stored before 2.1 are no longer refused. Thalamus reads them as
OpenCode itself does, so such a chat is prepared and installed like any other.
The build that npm's `@opencode-ai/cli` installs converts every chat into that
form. The refusal `unproven_version` stays for writer versions that aren't a
stable release, and `import.list_sources` already names it for the chat.

- `opencode2-list-sources.*`: the first chat's writer is OpenCode 1.19.6; the
  second one's is a prerelease, `supported: false` with `unproven_version`.
- `opencode2-prepare.*`: `import.prepare` refuses the second chat as
  `unsupported` with detail code `unproven_version`.
- `opencode2-install.*`: an `import.install` request without `prepare_id`,
  refused as `invalid_params` with detail field `prepare_id`.

`import_record_converted_samples_v4` checks these files against the handler
output, with only the temporary database path replaced. Run
`sha256sum -c SHA256SUMS` from this directory to verify the recorded files.
The v3 files are historical and no longer checked.
