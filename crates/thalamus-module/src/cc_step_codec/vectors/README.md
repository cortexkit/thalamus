# Admission tag vectors

Magic Context, the gateway's compaction provider, pins `admission-tags.json` by
commit for its own conformance tests and reproduces the splice results byte for
byte. Tell Magic Context's maintainers before changing the entry shape so its
reader can be updated too.

The file is a JSON array. Each entry has `name`, `raw_message`, and `expected`,
and exactly one of these edit forms:

- `part_index` and `number`: one tag insertion (the original form).
- `edits: [{part_index, number}, ...]`: one or more tag insertions. Indices must
  be strictly ascending with no duplicates. Readers must refuse out-of-order or
  duplicate indices, an empty list, both forms together, or neither complete form.

Both local readers use the same validation. `raw_message` is the transport-free message's exact JSON byte string,
with no `cache_control` anywhere. `part_index` is the native content index (0 for
scalar content); a `tool_result` targets its scalar content or its first text
child. Each edit inserts `§N§ ` immediately after its target string's opening
quote, preserving every other byte and the existing wrapper. `expected` is the
whole message after **every** edit has been applied; a single byte comparison
checks all tags, ordering, and offsets. Apply edits in descending native index
order or compute all byte offsets against `raw_message` before inserting. The optional
`raw_input` appears only on marker-strip cases and contains the message as Claude
Code sent it. The gateway test uses it to verify transport stripping; Magic
Context's reader ignores it because it tests the transport-free splice only.
