# Agent move with landed tool-result rides

These are receiver-side samples from a same-harness runner snapshot move. The
stand-in OpenCode 2 history has two notices from another module (here, short
"clock" notes such as Magic Context sends), each appended to a tool result instead
of sent as a separate message. The earlier notice has no `forms`
member and its tool result is below the retained runner window. The newer notice
has `forms: ["tool_result"]` and its tool result is still in the window. Moving
does not create another delivery or notice event for either one.

- `compaction-entries.json` is the serialized list of the two carriers' compaction
  entries mapped from the moved native rows before part numbering. Both tool
  parts list their notices as `delivered` items, including the one below the
  runner window.
- `session-read.json` is the unmodified `session.read` response body. The
  current ride appears as a notice on its carrying assistant message, not as a
  message of its own. This sample reads one message, the first in the window.

`SHA256SUMS` pins this capture and its README. A fresh capture has a different
session incarnation. To record one, set `THALAMUS_MOVED_RIDE_SAMPLES` to an
output directory and run:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib landed_rides_round_trip_inside_and_below_the_window
```
