# Claude Code role-client fixtures

These JSON files are byte-for-byte copies from commons commit
`77f10f0fcfe465e6cab567dcf1a1bf8901c54547` (the role-provider 0.2.0 publication):

| Local file | Upstream path |
| --- | --- |
| `transform.json` | `test-vectors/step-transform-provider-v1/claude-code.json` |
| `hooks.json` | `test-vectors/step-transform-provider-v1/claude-code-native-ingress.json` |
| `compaction.json` | `test-vectors/compaction-provider-v1/claude-code.json` |
| `messages.json` | `test-vectors/compaction-provider-v1/claude-code-native-ingress.json` |
| `bootstrap.json` | `test-vectors/compaction-provider-v1/claude-code-bootstrap.json` |

The bundle's generations, epochs and revision strings are deliberately synthetic.
They are test data, not production attachment pins. Attachment compares the entire
operator-selected supported bundle to both role descriptions and freezes the
unchanged selection at declaration. Only the wire majors and released role package
versions are fixed by this client. Tests adapt request identities or payload caps
explicitly when exercising paging, while keeping the published raw strings and
bootstrap digest as independent expectations.
