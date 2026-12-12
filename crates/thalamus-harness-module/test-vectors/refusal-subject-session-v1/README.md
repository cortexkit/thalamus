# refusal-subject-session-v1

Complete `reply_too_large` error bodies recorded from Thalamus against the
stand-in OpenCode 2 host. Both requests use a route bound to session `s1` and
ask for the same oversized text message. `detail.subject.session` is the
route's session name, not the runner's internal session reference.

| File | Request |
| --- | --- |
| `01-session-history.json` | `session.history {"from_ordinal":11,"limit":1,"media":"inline"}` |
| `02-session-read.json` | `session.read {"from_ordinal":11,"limit":1,"media":"inline"}` |

To record again, set `THALAMUS_RECORD_DIR` to an absolute output directory and
run `cargo test -p thalamus-harness-module --features test-support --lib -- an_entry_over_the_byte_cap_is_served_alone_but_one_over_the_frame_is_refused`.
With the variable unset, the test compares the recorded error bodies. Check the
files in this directory with `sha256sum -c SHA256SUMS`.
