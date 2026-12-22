# Antigravity: a message sent while the agent works, v1

A person sends a message while a tool call of an Antigravity run is running. The run goes
on: the call finishes, the model gets its whole result and then the message, and readers
see one run from start to end. The message counts as delivered once the agent has stored it
as a step of its own.

What the apps and Agent Coordination can read from it:

- `role.describe` declares the `steer` group, and its `delivery_order_modes` are
  `["steer", "idle_start"]`. `call_yield` is not declared: a running tool call is never cut
  short for a message. `tool_result` and `turn_system` are still missing.
- The answer to the message names the run it joins, without `delivered`. The message waits
  until the running tool call is over.
- `session.send_status` answers `delivered: {"as": "step", "ref": <message id>}` once it is
  in. The id is the message's row in the history.

Each pair holds the request and response JSON bodies. `role-describe`, `session-subscribe`
and `session-history-display` were read over the module's wire loop, as the reader
`occipital`; the subscription has no acknowledgement, so its reply file is an array of all
STREAM_DATA bodies in arrival order, from the first event of the session until the feed went
quiet after the run. `session-send-steer` and `session-send-status` are the owner's own
calls.

| File stem | What it shows |
| --- | --- |
| `role-describe` | The Antigravity route's declaration. |
| `session-send-steer` | The message, sent while the tool call runs, and its answer. |
| `session-subscribe` | The whole turn: one `run_started`, one tool call, one `run_finished`. |
| `session-send-status` | The message's receipt after the run. |
| `session-history-display` | The stored turn: prompt, call, result, the message, the answer. |

A message that comes while the model writes its last answer finds no later step to go in
with. Its run ends with that answer, and the message starts a run of its own: its
`session.send_status` then names that run and answers `{"as": "turn", "ref": <run id>}`.

## Re-record on Linux

The recorder uses a real Antigravity agent (1.6.1 for this set), the loopback model in
`probes/antigravity-linux/stand-in.py` and a fake `echo` provider. All words are made up. No
Google account or external model is used. The module generates the ids and times, so
re-recorded bytes need not match.

Fetch the agent with `bash probes/antigravity/fetch.sh linux-x64 <folder>`, unpack it on an
offline Linux builder and set `THALAMUS_ANTIGRAVITY_BIN` to the absolute path of the
executable. From the repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_STEER="$out/samples" \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only \
    -E 'test(=antigravity::host::tests_real::steers::real_antigravity_steer_joins_the_run_after_its_tool_call)'
```

The output folder must not exist yet. Check the set with `sha256sum -c SHA256SUMS` from its
folder.
