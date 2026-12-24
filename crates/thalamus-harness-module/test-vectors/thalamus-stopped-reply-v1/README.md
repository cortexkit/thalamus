# What is left of an answer that a person stopped

On each of three harnesses, a person asks something, stops the answer while the model is still
writing it, and asks again. Recorded on Linux against the real programs, OpenCode 2.6.7, Pi 1.11.0
and Antigravity 1.6.1, with a stand-in model. All words are made up. On OpenCode 2 and Pi, the chat
has one answered question before that, which the test's own start-up asks.

Each harness (`opencode2`, `pi`, `antigravity`) has six files. The five pages after the first were
taken after the second question was answered.

| File | What it shows |
| --- | --- |
| `<harness>-live-events.json` | The `event` of each frame that a reader got live. Frames without one are left out. OpenCode 2's list ends with the stopped run. |
| `<harness>-read.json` | `session.read` with `include_display_facts`. |
| `<harness>-history.json` | `session.history`. |
| `<harness>-history-display.json` | `session.history` with `form: "display"`. |
| `<harness>-entries.json` | `session.entries` with `detail: "full"`, as the compaction provider reads it. |
| `<harness>-next-request.json` | The body of the first model request after the stop. |

What a reader should know:

- **The unfinished words came live and are in no page.** The live reader got `Half of an answer`
  (`Held partial response.` on Antigravity). No page and no request holds them, and nothing tells
  the model about the stop.
- **No `message_finished` follows for the stopped reply.** `run_finished` with the reason
  `cancelled` ends it. No `display_reset` comes, so a reader may keep showing the words.
- **Ordinals and part numbers have no gap.** The second question has the ordinal and the number
  that the stopped reply would have had. The request shows the model the same numbers.
- **On Pi, one id has no message.** Pi writes in each entry which one came before it, and readers
  get its entries unchanged. So the `parentId` of the second question is the id of the stopped
  reply, which no page holds.

`SHA256SUMS` covers every other file here.

## Re-record on Linux

Fetch the three programs, with OpenCode's version named, because the script's default is older:

```sh
bash probes/opencode-linux/fetch.sh <folder> 2.6.7
npm ci --ignore-scripts --prefix pi-extension/thalamus
bash probes/antigravity/fetch.sh linux-x64 <folder> 1.6.1   # then unpack the archive
```

From the repository root, with `THALAMUS_OPENCODE2_BIN`, `PI_BIN` and `THALAMUS_ANTIGRAVITY_BIN`
set to the absolute paths of the executables:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_STOPPED_REPLY_SAMPLES=<existing empty folder> \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only -E 'test(a_stopped_reply_is_neither_shown_nor_sent)'
```

Ids, times and paths differ with each recording. Check the set with `sha256sum -c SHA256SUMS`
from its own folder.
