# Tool-result media refs v2

These are raw response bodies from the real-host PNG read tests on Linux, built
with `test-support`. The `tool_media_refs` group is declared in shipping builds
on all three hosts.

As in [v1](../tool-media-refs-v1/README.md), the loopback model asks the
plan-selected `read` tool for `fixture.png` and for the text-only `src/search.rs`.
The stand-in code-reading provider returns a synthetic blue pixel and synthetic
source lines. OpenCode 2's built-in tools are disabled; its `read` is the plan's
tool.

Each host folder contains:

- `session-read.json`: `session.read` with `media: "media_refs"` and
  `tool_media: "refs"`. As in v1, the PNG result keeps its native structure with
  the image payload replaced by a `media_ref`.
- `session-media-read.json`: the bytes for the PNG's digest, requested with
  `offset: 0, length: 69`, as in v1.
- `session-read-plain.json`: `session.read` with `media: "media_refs"` and no
  `tool_media` member. New in v2, it shows what readers get without opting in:
  the PNG tool output is the same joined text block an inline read serves,
  including the `[media not shown: … reason=not_requested]` marker. The
  text-only result is unchanged. Plain reads still serve refs for user
  attachments; this recording requests a PNG from a tool, not a user upload.

| Host | PNG tool output in the entry's `message` | Location of the opted-in ref within that output |
| --- | --- | --- |
| OpenCode 2.4.2 | `content[0].state.content` on the assistant entry with the PNG call | `[1].uri` |
| Pi 1.7.0 | `message.content` on the PNG `toolResult` journal entry, matched by `toolCallId` | `[1].data` |
| Claude Code 2.1.332 | `content[0].content` on the PNG `tool_result`, matched by `tool_use_id` | `[1].source.data` |

The 1×1 PNG is 69 decoded bytes, MIME `image/png`, SHA-256
`fce481932ea5d07a91c7991c09fdadb4bf78f9b4cc8f927188384231f9d12679`.
The tests compare each plain tool output with its inline counterpart, check the
opted-in descriptor is on the right call, and check the `session.media_read`
reply against the original bytes. Neither read page carries the PNG bytes.

To record again, stage the pinned binaries with `probes/opencode-linux/fetch.sh`
and `probes/claude-code-linux/fetch.sh`, install the local Pi and OpenCode plugin
packages with `npm ci`, and build the test holder binary that keeps the hosts
running:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
export THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness"
# Set THALAMUS_OPENCODE2_BIN, PI_BIN and THALAMUS_CLAUDE_CODE_BIN to the pinned binaries.
export THALAMUS_TOOL_MEDIA_SAMPLES="$(mktemp -d)"
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only --test-threads 2 --no-fail-fast -E 'test(/real_.*read_png_tool_media_refs/)'
```

The recorder keeps the response bytes as served; IDs and timestamps can vary
between runs. Verify the pinned files with `sha256sum -c SHA256SUMS` from this
folder. Publish a new version rather than replacing these bytes after readers
pin them.
