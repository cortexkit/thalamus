# OMP v1 edge fixtures

`measured.jsonl` contains exact JSON records extracted from an OMP 18.11.1 probe.

| Row | Observation |
| --- | --- |
| 1 | Ready notification with supported versions and frame limits |
| 2 | Prompt acknowledgement |
| 3 | Completed prompt that invoked the agent |
| 4 | Completed prompt that did not invoke the agent |
| 5 | Aborted prompt |
| 6 | Session settled notification |
| 7 | Restored follow-up message after abort |
| 8 | Refusal of the unknown `clear_queue` command |
| 9 | Extension widget request |
| 10 | End of a user's steering message |

`state-projection.json` is **not a measured complete frame**: the retained `FRAME get_state`
records truncate the model before the state fields. It combines observations of model
identity, the generated session ID, the anonymized session-file path,
`autoCompactionEnabled: false`, and settled state. The envelope/schema is source-derived from
`@oh-my-pi/pi-coding-agent@18.11.1/src/modes/rpc/rpc-types.ts:151–197,371–603`.

`source-image-restore.json` is a synthetic schema exercise, **not measured**. Image-bearing
queue returns and overflow flags are source-derived from pinned
`rpc-types.ts:309–317` and `RestoredQueuedMessage`; the flags are deliberately combined with
an image to ensure neither field is silently discarded by decoding. It is not an example of
a real overflow response. Commands in the Rust tests use the pinned `RpcCommand` schema
(`rpc-types.ts:35–64`) and measured BUSY_STEER/BUSY_FOLLOW text, not captured request bytes.
