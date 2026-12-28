# The first known account reset

Each folder contains the three replies for one synthetic run: `run.status`,
`run.result` and `session.head`. The runner and its store are real. The host
and Routing answers are scripted. Times are milliseconds on a test clock, not
dates to compare to the current time. No request should be sent from these files.

| Folder | What the app can show | What still controls the wait |
|---|---|---|
| `gateway-hold` | The first of three accounts resets at 1900000 (`seven_day`). | The account that refused the request said 4600000 (`five_hour`). |
| `paused` | The first of two accounts resets at 1007000 (`five_hour`). | `awaits.next_ms` stays 1600000 after restart. |
| `reserve-1` | One account. No reset time is known. | Retry after 120 seconds. |
| `reserve-2` | Two accounts. No reset time is known. | Retry after 120 seconds. |
| `reserve-3` | The first of three accounts resets at 1767225640000 (`five_hour`). | Retry after 120 seconds. |

Read `awaits.pool_reset` for the paused turn and `error.pool_reset` for a failed
turn. In these examples `session.head` names the same run as `run.result`.
It reports the pause in `last_run_state.awaits` or the error in `last_run_error`.
The three reserve cases were read after reopening the store. These are not
examples of an immediate refusal or a message still waiting to start.

To record a new set, set `THALAMUS_POOL_RESET_SAMPLES` to a new directory
relative to the repository root and run `cargo test --locked -p
thalamus-harness-runner --features test-support --lib pool_reset_`.
