# Neutral samples v1

Chats as they go into the converter for sealed history, and what comes out. All content is synthetic.

Each folder has two files, in the form that Model Runner's converter `broca-neutral` reads:

- `messages.json`: the closed messages, in order, exactly as they go into `normalize` and
  `encode_page`. The runner's real producers made them from one fixture chat per harness. Each has the
  fields of `ClosedMessage`; `media[].bytes` is Base64. `cuts` is empty in every message.
- `rows.json`: one object for each row that `encode_page` made. `records` has its records in the order
  in which they are written, each as `{name, body}`: `body` is the stored form (`Record::encode_body`)
  in Base64, with the run id `sample`. `media` has the row's files as `[{block, part, sha256}]`.

`<harness>-full` holds every kind of message that the harness's fixture has. In
`opencode2-lost-numbers` the part numbers of messages 3 to 5 are lost (`numbers_unknown`), and they can
have used every number up to 7: so message 6 starts at 8.

Reading `rows.json` back gives each message in its normal form (`normalize`), not always the bytes of
`messages.json`: for example, part ids become block positions.

`SHA256SUMS` covers every other file. To record a new version, run these with
`THALAMUS_SEALED_SAMPLE_DIR=<folder>`, in this order:

```text
cargo test -p thalamus-harness-runner --lib closed::tests::samples
cargo test -p thalamus-harness-archive --lib samples
```
