# Thalamus server-fallback replay sample

This sample copies `server-fallback-stored-1112` from the shared auth-plugin
fixture archive. The five source files and `SHA256SUMS` are byte-for-byte copies;
the original `README.md` records the source citations and capture procedure.

The response is constructed, not live session data: a real OpenCode 2.2.6 host
stored a mock Anthropic fallback response rewritten by the auth plugin at source
commit `2985762ef720f3f34bbe6aa338c228933dc25c7f`. The ordinary thinking
signature is synthetic. The original README does not identify a package release
for that source commit, so this sample does not claim a verified release version.

`opencode2-stored-message.json` has SHA-256
`47cde020b36fc28c5ecd8cb419b7ebbe85717ab7ecd1b125d5d5d7f1a7c92ac1`.
Verify all five original files with `sha256sum -c SHA256SUMS` in this directory.
This additional README is not part of the original checksum manifest.

The stored assistant has, in order, a signed fallback-boundary reasoning part,
the fallback model's signed reasoning, text, a completed read tool, and a signed
usage reasoning part. The companion next-request sample shows the auth plugin's
outgoing fallback/thinking/text/tool-use blocks, with the usage marker removed.
