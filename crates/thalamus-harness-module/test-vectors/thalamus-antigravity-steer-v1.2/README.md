# Antigravity: a message sent while the agent works, v1.2

This set holds everything the [v1 set](../thalamus-antigravity-steer-v1/) shows, recorded
again, and adds the pages an app builds the chat from, `session.read` and `session.head`, and
the page the compaction provider reads, `session.entries`.
Here the message comes from the person's app: `occipital` sends it, a sender the plan names,
with a `client_message_id`. In v1 the session's owner sent it. Right after it, the compaction
provider `magic-context` sends a reminder of its own from a plan template, also as a steer.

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
- The message's row in `session.read` carries its `run`, `send_id`, `sender`,
  `client_message_id` and `delivered_as: {"mode": "steer"}`, as on Claude Code. Only the
  run's last reply has `run.final: true`; the reply before the tool call has `false`.
- The reminder's row in `session.read` and its display row carry `sender: "magic-context"`
  and `notice: true`, so an app doesn't show it as the person's words.
- In `session.entries`, only the reminder's entry has a `notice`,
  `{"sender": "magic-context", "template": "reminder"}`. A person typed the other message in an
  app, so it has none, as the owner's own prompt has none. Version 1.1 of this set marked it
  `{"sender": "occipital"}`, which was wrong: a compaction provider leaves notices out of its
  summaries as the person's words.

Each pair holds the request and response JSON bodies. The pairs in the first table are `occipital`'s, except
`session-entries`, which is `magic-context`'s; the session's owner started the run. `role-describe`, `session-subscribe`,
`session-history-display`, `session-read` and `session-head` were read over the module's wire
loop. The subscription has no acknowledgement, so its reply file is an array of all
STREAM_DATA bodies in arrival order, from the first event of the session until the feed went
quiet after the run.

| File stem | What it shows |
| --- | --- |
| `role-describe` | The Antigravity route's declaration. |
| `session-send-steer` | The message, sent while the tool call runs, and its answer. |
| `session-subscribe` | The whole turn: one `run_started`, one tool call, one `run_finished`. |
| `session-send-status` | The message's receipt after the run. |
| `session-history-display` | The stored turn: prompt, call, result, the message, the reminder, the answer. |
| `session-read` | The same steps as the agent stored them, with the facts beside each. |
| `session-head` | The chat's head after the run. |
| `session-entries` | The same steps as the compaction provider reads them. |

## A message that comes too late for its run

A message that comes while the model writes its last answer finds no later step to go in
with. Its run ends with that answer, and the message then starts a run of its own. The three
`late-` pairs are `occipital`'s calls for such a message, sent in the next turn of the same
chat, after the pages above were read:

| File stem | What it shows |
| --- | --- |
| `late-session-send-steer` | The message, sent during the last answer. Its answer names the run that is still going. |
| `late-session-send-status-run-ended` | Right after that run's end: `pending`, with no run and no `delivered`. |
| `late-session-send-status-own-run` | After its own run: `delivered: {"as": "turn", "ref": <its own run id>}`. |

The end of the run a message was sent into never means that the message was delivered. Only
`delivered` says so. Without it, the message's own `state` says what became of it: `pending`
while it is still on its way, whatever `run_finished` or `run.status` say about that run.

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
