# What is left of an answer that a person stopped

On each harness, a person asks something and stops the answer while the model is still writing it.
Recorded on Linux against the real programs, OpenCode 2.6.7, Pi 1.12.0, Antigravity 1.6.1 and
Claude Code 2.1.358, with a stand-in model. All words are made up. On OpenCode 2, Pi and Claude
Code, the chat has one answered question before that.

Three harnesses (`opencode2`, `pi`, `antigravity`) have the six files of the first table. There the
person asks again after the stop, and the five pages were taken after that question was answered.

| File | What it shows |
| --- | --- |
| `<harness>-live-events.json` | The `event` of each frame that a reader got live. Frames without one are left out. OpenCode 2's list ends with the stopped run. |
| `<harness>-read.json` | `session.read` with `include_display_facts`. |
| `<harness>-history.json` | `session.history`. |
| `<harness>-history-display.json` | `session.history` with `form: "display"`. |
| `<harness>-entries.json` | `session.entries` with `detail: "full"`, as the compaction provider reads it. |
| `<harness>-next-request.json` | The body of the first model request after the stop. |

Claude Code has two stops, each with three files taken right after the stop, before anything else
is asked: `claude-code-text-…`, where the model was writing plain text, and `claude-code-say-…`,
where it was writing the arguments of a call to the tool that shows a message to the person.

| File | What it shows |
| --- | --- |
| `claude-code-<stop>-live-frames.json` | The whole frames that a reader got live, from the second question to the stopped run's end. |
| `claude-code-<stop>-read.json` | `session.read` with `include_display_facts`. |
| `claude-code-<stop>-history-display.json` | `session.history` with `form: "display"`. |

What a reader should know:

- **The unfinished words came live and are in no page.** The live reader got `Half of an answer`
  (`Held partial response.` on Antigravity, `The unfinished words.` on Claude Code). No page and
  no request holds them, and nothing tells the model about the stop.
- **`display_reset` comes, then `run_finished` with the reason `cancelled`,** in this order on
  every harness, and no `message_finished` for the stopped reply. A reader that shows
  the part it had seen keeps what the reset withdrew until the run's next event: `run_finished`
  with `cancelled` makes it that part, any other event drops it (runner contract §6.2). In the
  first version of this set no `display_reset` came.
- **Ordinals and part numbers have no gap.** The second question has the ordinal and the number
  that the stopped reply would have had. The request shows the model the same numbers.
- **On Pi, one id has no message.** Pi writes in each entry which one came before it, and readers
  get its entries unchanged. So the `parentId` of the second question is the id of the stopped
  reply, which no page holds.

`SHA256SUMS` covers every other file here.

## Re-record on Linux

Fetch the four programs, with OpenCode's version named, because the script's default is older:

```sh
bash probes/opencode-linux/fetch.sh <folder> 2.6.7
npm ci --ignore-scripts --prefix pi-extension/thalamus
bash probes/antigravity/fetch.sh linux-x64 <folder> 1.6.1   # then unpack the archive
bash probes/claude-code-linux/fetch.sh <folder>
```

From the repository root, with `THALAMUS_OPENCODE2_BIN`, `PI_BIN`, `THALAMUS_ANTIGRAVITY_BIN` and
`THALAMUS_CLAUDE_CODE_BIN` set to the absolute paths of the executables:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_STOPPED_REPLY_SAMPLES=<existing empty folder> \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only -E 'test(/stopped_reply::real_/)'
```

Ids, times and paths differ with each recording. Check the set with `sha256sum -c SHA256SUMS`
from its own folder.
