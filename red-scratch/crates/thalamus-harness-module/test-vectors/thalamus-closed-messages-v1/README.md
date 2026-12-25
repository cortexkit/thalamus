# thalamus-closed-messages-v1

One synthetic chat per harness, recorded by the runner's `four_native_chats_round_trip_with_different_page_sizes` test. Each JSON file contains `native_pages`, the `session.read` replies with display facts, Rich UI, and reply method requested where supported, and `closed`, the ordered `ClosedMessage` records the archive producer returns for the same chat. No live installation, external host, credentials, or personal data were used. The stand-ins supply native rows to the same runner entry and read mappings used for stored chats.

## Reading the files

| File | Native cases represented |
|---|---|
| `opencode2.json` | The tool part holds its result inline, including the photo attachment. The hosted search is marked provider-executed. The control compaction marker is not a displayed message. |
| `pi.json` | Separate result messages, including a photo attachment and a cut call. Text containing JSON stays text. The compaction marker is not a displayed message. |
| `claude-code.json` | A user message carries both text and a result; the result's recorded block index includes the text. A journal permission decision distinguishes a denied call from an ordinary tool error. Text containing JSON stays text. A Claude Code hosted search would be an opaque neutral block, so the producer refuses it rather than recording a lossy copy. |
| `antigravity.json` | Separate tool steps return text or an error. The native checkpoint is a mapped system step. The journal's tool-step projection does not expose result attachments, a typed JSON result, or the agent's hosted search as a complete tool part. |

Outside the Claude Code sample, the stored denial rows use their host's ordinary error shape. An unanswered call has no native message holding its result, even when Pi gives the model a synthetic error for it. The Claude Code journal identifies which blocks the host wrote on the person's behalf; the other samples do not claim that journal evidence. Antigravity does not declare Rich UI or display marks, and it cannot append a module's notice to a tool result as the other three hosts can.

`closed[].entry` has the native compaction part ids. `closed[].media[].data` is base64 for this JSON recording only; the Rust producer returns raw bytes. The digest is taken in that native part-id space and includes the media digests, display facts, checkpoint, result places, and listing and inline-result flags. A sealed file may renumber part ids before taking its own digest.

## Re-record on Linux

```sh
mkdir -p target/closed-recordings
THALAMUS_CLOSED_SAMPLE_DIR="$PWD/target/closed-recordings" \
  cargo test --locked -p thalamus-harness-runner \
  runner::closed::tests::four_native_chats_round_trip_with_different_page_sizes --lib
```

Check the committed files from this folder with `sha256sum -c SHA256SUMS`.
