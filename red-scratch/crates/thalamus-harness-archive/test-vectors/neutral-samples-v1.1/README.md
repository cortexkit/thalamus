# Neutral samples v1.1

One more chat for the converter of sealed history, beside those of
[`neutral-samples-v1`](../neutral-samples-v1/README.md), which still hold. The files have the form
that is described there. All content is synthetic.

`pi-cut` is the chat `pi-full` of v1 once more. The runner cut the result of its first call for the
model and left out 120 lines, 48,000 bytes. No chat of v1 has a result that was cut.

- In `messages.json` message 2 says it under `cuts`, by the call's part:
  `{"call_1": {"bytes_omitted": 48000, "lines_omitted": 120}}`.
- In `rows.json` only the `Input` record of message 3 differs from v1. That message holds the
  result, and the result's block now has `cut` with these two numbers.

`cuts` is not a member of `NeutralMessage` in `broca-neutral` yet, so a reader of these files has to
set it by itself.

`SHA256SUMS` covers every other file. To record a new version, run these with
`THALAMUS_SEALED_SAMPLE_DIR=<folder>`, in this order:

```text
cargo test -p thalamus-harness-runner --lib closed::tests::samples
cargo test -p thalamus-harness-archive --lib samples
```
