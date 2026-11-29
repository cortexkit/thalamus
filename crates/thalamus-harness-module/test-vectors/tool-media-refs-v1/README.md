# Tool-result media refs v1

These are raw response bodies from the real-host PNG read tests on Linux at
Thalamus commit `10d76579066f2096134096744da87f0542892e44`, built with
`test-support`. Shipping builds do not declare `tool_media_refs`.

The loopback model asks the host to run the plan-selected `read` twice: once for
`fixture.png` and once for the text-only `src/search.rs`. The test provider stands
in for AFT, the plan's code-reading tool provider, and returns a synthetic blue
pixel and synthetic source lines. The OpenCode 2 rig, like the shipped hosted
runner, disables OpenCode's built-in tools; its `read` is the plan's tool, not
OpenCode's built-in `read`.

Each host folder contains `session-read.json`, a `session.read` page requested with
`media: "media_refs"` and `tool_media: "refs"`, and `session-media-read.json`, the
reply for the picture's digest with `offset: 0, length: 69`. The text-only result is
in the same page and has no picture. Tool-call IDs associate results with their
calls; no additional `media` member is added to the raw read envelope.

| Host | Where the host keeps the bytes | Descriptor in the recorded `message` body |
| --- | --- | --- |
| OpenCode 2.4.2 | Server database, as a `data:` URL on a tool-result file in the tool call's state | `content[0].state.content[1].uri` on the assistant entry with the PNG call |
| Pi 1.7.0 | JSONL journal, base64 `data` on an image block in a `toolResult` message | `message.content[1].data` on the PNG `toolResult`, matched by `toolCallId` |
| Claude Code 2.1.332 | Session JSONL, base64 `source.data` on an image block inside a `tool_result` | `content[0].content[1].source.data` on the PNG `tool_result`, matched by `tool_use_id` |

The 1×1 PNG is 69 decoded bytes, MIME `image/png`, SHA-256
`fce481932ea5d07a91c7991c09fdadb4bf78f9b4cc8f927188384231f9d12679`.
The tests project the raw native bodies with the pinned llm-runner decoders,
check the picture is on the right call, and check `session.media_read` against
the original bytes. The pages contain no image bytes or private file paths.

To record again, stage the pinned binaries with `probes/opencode-linux/fetch.sh`
and `probes/claude-code-linux/fetch.sh`, install the local Pi and OpenCode plugin
packages with `npm ci`, and build the holder:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
export THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness"
# Set THALAMUS_OPENCODE2_BIN, PI_BIN and THALAMUS_CLAUDE_CODE_BIN to the pinned binaries.
export THALAMUS_TOOL_MEDIA_SAMPLES="$(mktemp -d)"
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only --test-threads 2 --no-fail-fast -E 'test(/real_.*read_png_tool_media_refs/)'
```

The recorder keeps the response bytes as served; IDs and timestamps can vary
between runs. Verify these pinned files with `sha256sum -c SHA256SUMS` from this
folder. Publish a new version rather than replacing these bytes after readers pin
them.
