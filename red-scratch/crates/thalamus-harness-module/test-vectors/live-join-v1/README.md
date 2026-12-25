# Joining a live reply

Each JSON file comes from a real host answering a loopback stand-in model request.
`frames` is the stream for `session.subscribe` with `from: "live"`, opened after
the runner saw the third text piece (or second reasoning piece).
`from_start_frames` has the same subscription options but opened before the send.
Both arrays stop at the assistant reply's stored `message_finished` frame,
inclusive. Each line in an array is one unchanged compact JSON stream-data body,
between the indentation and the optional comma. `read` is the following
`session.read` page with display facts for the new turn, including the full stored
assistant reply. For Pi, this page starts after the host rig's imported seed turn.

| File | Host and join point |
| --- | --- |
| `opencode2-text.json` | OpenCode 2.5.1, during the six-piece text reply. |
| `opencode2-reasoning.json` | OpenCode 2.5.1, during a four-piece reasoning block before the six-piece text reply. |
| `pi-live-ids.json` | Pi 1.11.0, during the text reply before the journal write, with `live_ids: true`. |
| `pi-default.json` | Pi 1.11.0, at the same point without `live_ids`; no text streams under a temporary ID by design. |

In both text-streaming cases the joining feed starts its display with a reset and
the first three pieces in one delta, then gets the last three pieces separately.
The OpenCode reasoning case does the same with the first two reasoning pieces,
then streams the rest of the reasoning and the text. The default Pi feeds get
the whole text in one delta under the durable `mid` at storage instead.

To record again, stage the pinned hosts and the holder with test support on
Linux as described in `STRUCTURE.md` under “Tests that need a real host”. Use a
fresh output directory to avoid overwriting this published sample:

```sh
export THALAMUS_LIVE_JOIN_SAMPLES=/path/to/new/output
cargo nextest run --locked -p thalamus-harness-module --features test-support \
  --lib --run-ignored only --test-threads 1 -E 'test(/records_live_join/)'
(cd "$THALAMUS_LIVE_JOIN_SAMPLES" && sha256sum *.json > SHA256SUMS)
```

The provider waits for a new frame at each piece rather than sleeping. The
three streaming cases compare each block on both feeds against the stored text;
the tests write the recording before checking that equality. IDs and times
come from the run, so a new recording need not match these checksums.
