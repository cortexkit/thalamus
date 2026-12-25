# thalamus-around-message-v1

Reader samples for Chat Views opening a chat at a message. Each host ran one
synthetic chat with two sends and two completed runs. The first run made one
`conformance_echo` plan-tool call and then produced its final answer; the second made a
plain answer. Thus the first run has two `step.finished` hints and the second has one.
No installed login, personal prompt, or external model was used.

## Versions and rig

- OpenCode **2.5.1**, Pi **1.10.0**, and Claude Code **2.1.346**, each in its own real
  host process;
- the pinned daemon at **`d9356efa43fb58bc63e8c8ccf60ae4a2094066a4`**
  (`subc-daemon` **0.58.6**), with a private store and bus;
- `cortexkit-role-llm-runner` **0.10.30**, conformance kit **0.19.31**, and Thalamus's
  `thalamus-harness` module **0.1.0**;
- Thalamus production source **`f3d62043e68e4b83787ce9afa4ff408c74410293`**, which
  includes `turn_ended.session`, `start_message`, and `first_reply`;
- the conformance rig's scripted loopback model and synthetic tool provider.

The recorder is the ignored `real_runner_around_message_capture` test in
`probes/harness-llm-runner-conformance/tests/live.rs`.

## Files

The `opencode2/`, `pi/`, and `claude-code/` folders each contain these files:

| File | Recorded operation or event |
|---|---|
| `01-role-describe.json` | `role.describe {}` on the session's management route. |
| `02-session-head.json` | `session.head {}` after both replies. |
| `03-session-read.json` | `session.read {from_ordinal: 1, limit: 200, include_display_facts: true}`, also with `include_rich_ui: true` when `role.describe` declares `rich_ui_stamp`. This reads the whole chat. |
| `04-turn-1-history-from-first-assistant.json` | `session.history {from_mid: <first assistant mid of run 1>, limit: 1}`. |
| `05-turn-2-history-from-first-assistant.json` | `session.history {from_mid: <first assistant mid of run 2>, limit: 1}`. |
| `06-unknown-mid-refusal.json` | The exact transport ERROR body for `session.history {from_mid: "mid-around-message-never-existed", limit: 1}`. |
| `07-turn-1-turn-started.json` | Canonical `turn_started` body for run 1. |
| `08-turn-1-step-1-finished.json` | First live `step.finished.v1` body for run 1. |
| `09-turn-1-step-2-finished.json` | Second live `step.finished.v1` body for run 1. |
| `10-turn-1-turn-ended.json` | Canonical `turn_ended` body for run 1. |
| `11-turn-2-turn-started.json` | Canonical `turn_started` body for run 2. |
| `12-turn-2-step-1-finished.json` | Live `step.finished.v1` body for run 2. |
| `13-turn-2-turn-ended.json` | Canonical `turn_ended` body for run 2. |

Management replies are the answer inside Thalamus's `{"result": ...}` envelope, not the
envelope itself, pretty-printed with one final newline. The unknown-mid file preserves
the refusal's fields and values in the same form. Run-event files are compact canonical
JSON bodies with one final newline. Turn lifecycle notices carry no NATS payload: their
canonical bodies are what `events_get` serves. The recorder matches those exact retained
bodies to the two completed runs; step files preserve the live payloads as received
from the private bus.

Turn events carry the run-derived turn token as `turn_id`. A `turn_ended` also names the
bound `session`, the person's `start_message`, and the run's `first_reply`. A step hint
names its run as `run_id` and its assistant message as both `step_id` and `message_id`.
The recorder requires `start_message` to equal the run's user `mid` in `session.read`,
and `first_reply` to equal both its first assistant `mid` there and the first step's
`message_id`. The history replies demonstrate that `from_mid` finds that first assistant
message of each run. The refusal for the unknown mid is `unknown_mid`, with message
`no such message in the surviving history`.

## Run references in these recordings

Each `start_message` below is also the run's first user `mid` in `03-session-read.json`.
Each `first_reply` is the run's first assistant `mid` in that read, the message returned
by its `04`/`05` history file, and its first `step.finished.message_id`.

| Host | Turn | `turn_id` | `start_message` = user `mid` | `first_reply` = assistant `mid` |
|---|---:|---|---|---|
| OpenCode 2 | 1 | `2cec3caafe1b0992bad181859a93fcf0` | `msg_2762356770019VTxgdYX3EG8li` | `msg_2762356d60014AH38pVFFbTc8o` |
| OpenCode 2 | 2 | `c2b27caa1fe1b2b9ec6ace22a73a536e` | `msg_276235d06001Y4apyqH5Mid9gb` | `msg_276235d64001z01lmG5QU77KmO` |
| Pi | 1 | `7afcc9755892086686f46ccbe134e0c1` | `7e0331a7` | `9bad3358` |
| Pi | 2 | `c2f61a8c3b297f590d100ee4e2e18a6f` | `96923d71` | `c8398b1c` |
| Claude Code | 1 | `b57a981deb8e14484ee742ae066ca21d` | `44278420d72949c3ecb676608e406817d3f05513a727cae735adf1f377f921de` | `msg_conformance_1` |
| Claude Code | 2 | `bfb3e96fd2855325f1967071f6b58a3d` | `5b056973cfadbc1c13c7567ecd261bce4cf83cae36fb44abe8dc971a8f9e56c9` | `msg_conformance_3` |

The second step of turn 1 names `msg_2762357e5001hRAb6Yc7hXVXZ7` on OpenCode 2,
`c06e41c8` on Pi, and `msg_conformance_2` on Claude Code. Turn 2 has only its first step.

Only machine-specific scratch, repository, home, and temporary path prefixes were
normalized beneath `/scratch`. The recorder refuses machine paths, user paths, and
email-shaped tokens before writing a file. All remaining ids and content are synthetic.

## Re-recording

Use a clean tracked checkout, Linux, Python 3, Rust, npm, and a checkout of the
`cortexkit/subconscious` repository containing the daemon pin. Every output folder must
be new. The script stages the pinned
host (and runs `npm ci` for Pi), builds the private daemon, and runs the ignored capture
test once:

```sh
KIT_SUBCONSCIOUS_SOURCE=/path/to/subconscious \
KIT_HOST=opencode2 \
THALAMUS_AROUND_MESSAGE_CAPTURE=target/around-message-capture/opencode2 \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh

KIT_SUBCONSCIOUS_SOURCE=/path/to/subconscious \
KIT_HOST=pi \
THALAMUS_AROUND_MESSAGE_CAPTURE=target/around-message-capture/pi \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh

KIT_SUBCONSCIOUS_SOURCE=/path/to/subconscious \
KIT_HOST=claude-code \
THALAMUS_AROUND_MESSAGE_CAPTURE=target/around-message-capture/claude-code \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh
```

For a remote builder that cannot see the sibling checkout, produce the same two inputs
the script otherwise derives from it, in an untracked folder at the checkout root:

```sh
mkdir -p daemon-pin
pin=d9356efa43fb58bc63e8c8ccf60ae4a2094066a4
git -C /path/to/subconscious archive "$pin" | gzip > daemon-pin/sub.tar.gz
git -C /path/to/subconscious cat-file commit "$pin" > daemon-pin/sub.commit
```

Then replace `KIT_SUBCONSCIOUS_SOURCE=/path/to/subconscious` in a command above with
`KIT_SUBCONSCIOUS_ARCHIVE=daemon-pin/sub.tar.gz` and
`KIT_SUBCONSCIOUS_COMMIT=daemon-pin/sub.commit`. Remove that staging folder afterwards;
it is not part of the sample set.

After all three captures, place the host folders and this README in a new set and run:

```sh
sha256sum README.md claude-code/*.json opencode2/*.json pi/*.json > SHA256SUMS
sha256sum -c SHA256SUMS
```

`SHA256SUMS` covers every other file in this folder and excludes itself. Once another
consumer pins the set, do not change it in place: publish a new version beside it.
