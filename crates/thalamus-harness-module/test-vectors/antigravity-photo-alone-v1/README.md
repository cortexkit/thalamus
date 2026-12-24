# Antigravity: a photo without words

Recorded against the real Antigravity agent 1.6.1 on Linux, with stand-ins for the model and
the tools. Each pair holds the request and response JSON bodies. Words and pictures are made up.
The chat has a compaction provider.

A person says hello, then sends a picture without a word. The model calls `echo`. While the tool
runs, the person sends a second picture without a word, which joins the turn after the tool's
answer.

- `role-describe`: `media_only_send` is declared beside `attachments`.
- `session-send`: the first picture. The request has `content` and no `prompt`.
- `session-send-steer`: the second picture, with an empty `prompt`, which means the same.
- `session-read-media-refs` (`media: "media_refs"`): each message holds its picture and nothing
  else. No text part stands for the missing words.
- `session-read`: a plain read holds no bytes. Its one part says what isn't shown.
- `session-history-display`: the row's `text` is empty and its one part is a `file`.
- `session-entries`: what the compaction provider reads. The entry's one part is a `file`.
- `session-subscribe`: every STREAM_DATA body from the session's first event until the feed went
  quiet after the run.

The agent wraps every message for the model in words of its own, also one without words. No reader
gets those.

`SHA256SUMS` covers every other file here.

## Re-record on Linux

Fetch the agent with `bash probes/antigravity/fetch.sh linux-x64 <folder>`, unpack it on an
offline Linux builder and set `THALAMUS_ANTIGRAVITY_BIN` to the absolute path of the executable.
From the repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_PHOTO_ALONE="$out/samples" \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only \
    -E 'test(=antigravity::host::tests_real::pictures::alone::real_antigravity_takes_a_photo_without_words)'
```

The output folder must not exist yet. Check the set with `sha256sum -c SHA256SUMS` from its
folder.
