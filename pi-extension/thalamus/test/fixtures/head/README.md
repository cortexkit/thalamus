# Real Pi head fixtures

Byte-identical copies of the module's `pi-1.3.0.jsonl` and `pi-1.4.0.jsonl`.
The authoritative recording notes, native entry/context table, `!!` behavior,
and npm source-line citations are in
[`crates/thalamus-harness-module/src/runner/fixtures/pi/README.md`](../../../../../crates/thalamus-harness-module/src/runner/fixtures/pi/README.md).
`provenance.json` includes npm SHA-512 integrity, tarball and fixture SHA-256,
and the final leaf. Regenerate both consumers on Linux with network access:

```sh
python3 probes/pi/make_head_fixtures.py
```

| npm package | Tarball SHA-256 |
| --- | --- |
| `@earendil-works/pi-coding-agent@1.3.0` | `ae2785e870b81a8c8e1d44510a57b5ee0bfc9e974679ac2faaada4aabee3d3c0` |
| `@earendil-works/pi-coding-agent@1.4.0` | `d155c16ef6fa00960fbf58b2911536e80b05f33700e0b14fbd08967ede0c7428` |

Each recording has a header and 24 native entries, including string/array user
messages, thinking/text/toolCall, image tool result with details, model switch,
custom message, both bash forms, branching, context edit and a real `turn_end`
compaction draft. A final label becomes the non-message leaf; provenance records
an unpersisted branch switch and reload restoring that label as leaf. Only IDs,
paths, timestamps and durations are sanitized;
content and native entry shapes are preserved. No real Pi home is used.
