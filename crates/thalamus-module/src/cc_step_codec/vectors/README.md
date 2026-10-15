# Admission tag vectors

Magic Context, the gateway's compaction provider, pins `admission-tags.json` by
commit for its own conformance tests and reproduces the splice results byte for
byte. Tell Magic Context's maintainers before changing the entry shape so its
reader can be updated too.

The file is a JSON array of `{name, raw_message, part_index, number, expected}`
entries. `raw_message` is the transport-free message's exact JSON byte string,
with no `cache_control` anywhere. `part_index` is the native content index (0 for
scalar content); a `tool_result` targets its scalar content or its first text
child. `expected` inserts `§N§ ` immediately after the target string's opening
quote, preserving every other byte and the existing wrapper. The optional
`raw_input` appears only on marker-strip cases and contains the message as Claude
Code sent it. The gateway test uses it to verify transport stripping; Magic
Context's reader ignores it because it tests the transport-free splice only.
