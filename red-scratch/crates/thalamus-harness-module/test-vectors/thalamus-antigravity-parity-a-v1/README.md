# Antigravity: what a chat can do as on the other harnesses, v1

An Antigravity chat now takes back a waiting message, puts one into the running turn, stops
everything it runs, lists a run's tool calls, resolves the number of a message and can be
released, as chats on OpenCode 2, Pi and Claude Code do. Each file pair is one request and
its answer.

What the apps, Agent Coordination and Magic Context can read from it:

- `role.describe` declares the groups. `retention` and `session_retention` carry their limits,
  and `max_steps` is taken in `stop_when`.
- A waiting message can be withdrawn until the agent has it. From then on `session.retract`
  answers `already_started`.
- `session.promote` puts a queued message into the running turn. The agent gets it after the
  running tool calls, with their whole results, as any message sent during a turn.
- `session.read` with `tag` and `call_key` names the message and part a number stood for when
  the model made that call. `window: "history"` also finds a number below the view's cut. A
  message the agent has emptied since is served with its original words. Only a chat with a
  compaction provider has numbers.
- A call's `call_key` is `g:<conversation id>/<step id>/<call id>`. Use it as it is served.
- `session.release` answers `deleted` when no turn was running, `pending` otherwise. The
  agent's files go; the billing records stay until Astrocyte has read them.
- A `retention_policy` with `backup: true` is refused `backup_unsupported`: the messages of an
  Antigravity chat are not backed up yet.

| File stem | What it shows |
| --- | --- |
| `role-describe` | The Antigravity route's declaration. |
| `run-tool-calls` | The one call of the first run, with its outcome and result. |
| `session-read-tag` | The number of the first prompt, as the first call saw it. |
| `session-retract` | A waiting message is withdrawn while a tool call runs. |
| `session-promote` | Another waiting message goes into the running turn. |
| `session-read-tag-history` | The first prompt's number again, after the view cut it. |
| `session-stop-all` | The running turn and its tool provider are stopped. |
| `session-release` | The chat is released with no turn running. |

All pairs were read over the module's wire loop as the chat's owner, in this order, in one
chat.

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
THALAMUS_RECORD_ANTIGRAVITY_PARITY="$out/samples" \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only \
    -E 'test(=antigravity::host::tests_real::parity::samples::real_antigravity_records_the_parity_samples)'
```

The output folder must not exist yet. Check the set with `sha256sum -c SHA256SUMS` from its
folder.
