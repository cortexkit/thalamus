# OMP v1 edge fixtures

`measured.jsonl` retains exact JSON bytes after the log prefix, in the following order.
These are private probe logs retained under `.cortexkit/internal-docs/designs/`, not
committed fixtures. The table identifies the original record for each copied row:

| Row | Source |
| --- | --- |
| 1 | `harness-step3-omp-hooks.log:4` |
| 2 | `harness-step3-omp-hooks.log:12` |
| 3 | `harness-step3-omp-hooks.log:27` |
| 4 | `harness-step3-omp-hooks.log:11` |
| 5 | `harness-step3-omp-hooks.log:68` |
| 6 | `harness-step3-omp-hooks.log:51` |
| 7 | `harness-step3-omp-summary.log:50`, nested `response` |
| 8 | `harness-step3-omp-summary.log:18` |
| 9 | `harness-step3-omp-process.log:5` |
| 10 | `harness-step3-omp-process.log:21` |

`state-projection.json` is **not a measured complete frame**: the retained `FRAME get_state`
lines truncate the model before the state fields. It combines the model identity projection
from `harness-step3-omp-process.log:8`, the generated session id, session-file path and
`autoCompactionEnabled:false` observation from
`harness-step3-omp-summary.log:5` (private path anonymized), and the settled-state projection
from `harness-step3-omp-summary.log:9`. The envelope/schema is source-derived from
`@oh-my-pi/pi-coding-agent@18.11.1/src/modes/rpc/rpc-types.ts:151–197,371–603`.

`source-image-restore.json` is a synthetic schema exercise, **not measured**. Image-bearing
queue returns and overflow flags are source-derived from pinned
`rpc-types.ts:309–317` and `RestoredQueuedMessage`; the flags are deliberately combined with
an image to ensure neither field is silently discarded by decoding. It is not an example of
a real overflow response. Commands in the Rust tests use the pinned `RpcCommand` schema
(`rpc-types.ts:35–64`) and measured BUSY_STEER/BUSY_FOLLOW text, not captured request bytes.
