# thalamus-quick-session-direct-v1.1

Chat Views' direct llm-runner calls to `thalamus-harness`, recorded on a Linux
build server with the checksummed OpenCode **2.5.1** binary, a loopback
stand-in model, and a fresh test store. The test supplies the daemon's route
bindings directly to the runner, as the real-host suite does. Neither a live
daemon nor a supervising chat agent is started. The workspace's test
daemon pin is `d9356efa43fb58bc63e8c8ccf60ae4a2094066a4` (`subc-daemon` 0.58.6).

The first `session.send` on each chat is from `reserved:prefrontal-core` on a
`head` scope without an `agent_id`. The quick-session open samples in prefrontal
contain the management exchange, not its first-send runner plan. The test uses
a synthetic plan with the same model-in-plan and reader/sender shape as
prefrontal's quick-session plan builder; it omits persona and compaction
providers. The sender entry enables `idle_start` and `interrupt`. Thalamus
reports the resulting grant, including `steer` and `turn_system_cleared`, in
`session.head`.
The plan spells Chat Views' module as `occipital`. Chat Views' route has the
attested principal `reserved:occipital`, the bind `{harness: "opencode2", session:
"ses_quickchatdirect1"}`, and no metadata granting it access through the owner's
prefrontal scope. The two negative send cases vary one thing at a time: the
caller on that chat, then the chat's plan.

Unary files contain the actual RESPONSE body (`{"result": ...}`) or the bare
ERROR body, without daemon transport headers. Watch files are arrays of the
bare STREAM_DATA bodies, in delivery order, without transport headers. IDs,
cursors, and times were left as served; they are examples, not values to reuse
against another runner. All prompts and the one-pixel PNG are synthetic.

| File | Request or observation |
|---|---|
| `01-role-describe.json` | `role.describe {}` on the Chat Views route |
| `02-session-head.json` | `session.head {}`; `sender` is Chat Views' grant and `input` reports allowed modalities and MIME types, with no numeric limits in this reply |
| `03-session-read.json` | `session.read {limit: 20, include_display_facts: true, media: "media_refs", tool_media: "refs"}`; the newest page |
| `04-session-history.json` | `session.history {from_mid, limit: 1}` with the first held message's ID from `03` |
| `05-transcript-watch.json` | `session.subscribe {from: "start"}` through the first turn's `run_finished` |
| `06-transcript-reconnect.json` | `session.subscribe {from: <cursor>}` with the first frame's cursor from `05`; replay begins with the next durable event |
| `07-session-send.json` | First reply to `session.send` with `send_id: "quick-second"` and `delivery: ["steer", "idle_start"]` |
| `08-second-run-events.json` | The second turn through `run_finished`, as followed by the reconnected watch |
| `09-display-watch.json` | `session.subscribe {from: "live"}` opened before the second send, through its `run_finished`; display and control share this stream |
| `10-send-status.json` | `session.send_status {send_id: "quick-second"}` after the second turn's end; it reports the run ID and delivery after the initial `pending` in `07` |
| `11-send-before-stop.json` | First reply to Chat Views' `session.send` with `send_id: "quick-stop"`; the model holds its reply |
| `12-run-cancel.json` | `run.cancel {run_id}` as Chat Views, once the model has received that turn's prompt |
| `13-stopped-run-events.json` | A live watch opened before the stopped turn, through its `run_finished` |
| `14-run-status-after-stop.json` | `run.status {run_id}` after the Stop |
| `15-upload-begin.json` | `session.upload_begin` with the PNG's `mime`, byte count and SHA-256 |
| `16-upload-append-first.json` | `session.upload_append` with `upload_id`, `offset: 0` and the first chunk as base64 `data` |
| `17-upload-status.json` | `session.upload_status {upload_id}` after the first chunk |
| `18-upload-append-second.json` | `session.upload_append` with the remaining bytes |
| `19-upload-commit.json` | `session.upload_commit {upload_id}` |
| `20-send-picture.json` | First reply to `session.send` with `send_id: "quick-picture"` and `content: [{type: "upload", upload_id}]` |
| `21-read-picture.json` | The `03` read again after the picture turn, now carrying the picture's `media_ref` |
| `22-media-read.json` | `session.media_read {sha256, offset: 0, length}` using the picture ref from `21` |
| `23-send-unlisted-caller.json` | Refused send as `reserved:unlisted-sample` on the first chat |
| `24-send-unlisted-chat.json` | Refused send as Chat Views on `ses_quickchatunlisted1`, whose plan does not name it |
| `25-head-never-held.json` | `session.head {}` as Chat Views on `ses_quickchatmissing1`, which was never opened |
| `26-read-never-held.json` | The `03` read on that same never-held name |
| `27-owner-release.json` | `session.release {}` as the scope owner of the first chat |
| `28-head-after-release.json` | `session.head {}` as Chat Views on the first chat immediately after the release reply |
| `29-read-after-release.json` | The `03` read as Chat Views on that same released chat |

Both unlisted sends return `scope_owner_mismatch`. The never-held name does not
return `session_unknown`: its head carries only the history version and
incarnation, and its read adds an empty `messages` array. The owner's release
returns `pending`. While that release is pending, Chat Views' head names the
release and its read still serves the transcript. The Stop returns `ack`; the
run status says `cancelled` even though the interrupted model step's finish is
`error`.

## Recording

From the repository root on Linux, using an empty output directory:

```sh
T=${TMPDIR:-/tmp}
bash probes/opencode-linux/fetch.sh "$T/oc2" 2.5.1
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
export THALAMUS_OPENCODE2_BIN="$T/oc2/opencode"
export THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness"
export THALAMUS_QUICK_SESSION_SAMPLES="$(mktemp -d "$T/quick-session.XXXXXX")"
NEXTEST_CONFIG=$(mktemp "$T/quick-nextest.XXXXXX")
printf '[profile.default]\nslow-timeout = { period = "60s", terminate-after = 4 }\n' > "$NEXTEST_CONFIG"
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only --config-file "$NEXTEST_CONFIG" \
  -E 'test(=runner::tests_opencode2_real::quick_session_direct::real_opencode2_records_quick_session_direct)'
```

`SHA256SUMS` covers every numbered sample and this README. Verify with
`sha256sum -c SHA256SUMS` in this directory. To change the published set, record
a new version rather than overwriting these files.

