# Neutral samples v1.2

Claude Code's chat of [`neutral-samples-v1`](../neutral-samples-v1/README.md) once more, for the
converter of sealed history. The files have the form that is described there. All content is
synthetic, and the other chats of v1 and v1.1 still hold.

New is `reply_model` on each reply in `messages.json`: the model that wrote it and its provider, as
Claude Code's own message says it. In `rows.json` the reply's row then names that model, too.

`SHA256SUMS` covers every other file. To record a new version, run these with
`THALAMUS_SEALED_SAMPLE_DIR=<folder>`, in this order:

```text
cargo test -p thalamus-harness-runner --lib closed::tests::samples
cargo test -p thalamus-harness-archive --lib samples
```
