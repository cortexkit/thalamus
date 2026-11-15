# Step records

Each `<test>.<k>.jsonl.gz` holds one recorded session: every model request the extension
rendered for it, one record per line. A record is what the extension's own recorder wrote
(`../../head/record.ts`): the request's messages as the `context` hook received them, the
module's answer, the leaf and every entry of Pi's session the render read, and the
messages the render answered.

They were recorded on a real Pi 1.5.0 by the module's real-host tests
(`pi_head::open::tests`), whose model is a stand-in. They hold no conversation of a
person.

`../same-bytes.test.ts` renders every recorded request again, from the record alone, and
requires the recorded bytes.

## Recording them again

Record when a change to the module or the extension is meant to change what a request
holds. Run the real-host tests with `THALAMUS_STEP_RECORDS_DIR` naming an empty folder,
then pack it with the packer the OpenCode 2 plugin's records use:

```sh
THALAMUS_STEP_RECORDS_DIR=<folder> PI_BIN=<pi> \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/pi_head::open::tests/)'
python3 ../../../../opencode2-plugin/thalamus/test/step-records/pack.py <folder> .
```

The packer leaves out a test whose records are larger than 6 MB together and names it.

## Recordings of live sessions

A recording of a live agent holds its conversation. It is never committed and never
leaves the machine it was made on. The test also replays a folder named by
`THALAMUS_STEP_RECORDS`.
