# Stored tool result edits, version 1

These vectors pin compaction 0.4.2's tool-result replacement rule (contract section
W6.2) under host render epoch 3. The OpenCode 2
plugin, Pi extension and Claude Code gateway read the same JSON files. Do not change
this published set in place; publish a new version for a different contract.

Each file contains:

- `stored.status`: `completed` or `error`. A failed call has text and no attachments.
- `stored.content`: a string, or an ordered array of text and image items. A text item
  has `type: "text"` and `text`; an image has `type: "image"`, `media_type` and base64
  `data`. The bytes are opaque test payloads, not decodable image files.
- `edits`: the ordered `field`/`value` replacements of one tool part. Attachment ids
  are the decimal **stored content indices**, counting text items too. String content
  has no attachments. Other plan fields (number prefixes and rides) are disabled in
  the adapters so these cases isolate the result edits.
- `rendered.content`: the expected ordered items, with string results normalized to a
  single text item for comparison across hosts. Each adapter also checks the host's
  failed-result marker. `rendered.refused: "unknown_attachment"` instead means the
  renderer must refuse; each host keeps its existing refusal transport. A keep-one
  edit on string content or a failed call is therefore a refusal, not a kept text item.

When output is replaced and only one text item with no attachment remains, each host
uses its own established plain text form (a scalar on OpenCode 2 and Claude Code, a
text block on Pi). The per-host epoch tests pin those bytes against the previous epoch;
the vectors normalize the container only for cross-host comparison. Without an output
replacement, the original text container stays unchanged.

An output replacement occupies the first text item's place (the front if none),
removes the other text items and keeps every unedited attachment where it was.
Attachment selection always uses stored indices, even when output is replaced in
the same view. Both edit orders have the same expected result. Keeping no images
and keeping one image are tested independently, including both edit orders.

`SHA256SUMS` hashes all JSON files, sorted by filename. The three adapters verify
these checksums before running the vectors. Expected sequences are explicit fixture
values, not computed with the renderer's transformation.
