# thalamus-follows-folder-v1.1

What readers see when a scope names a different working folder for a chat. The runner
records these replies and frames with a stand-in host and a fixed clock. The recorder
replaces the test's temporary path and randomly generated session incarnation ID with example values.

| File | What it shows |
|---|---|
| `direct-refusal.error.json` | A new `session.send` cannot open the live scope's folder. |
| `queued.send-status.reply.json` | The queued send did not reach the host: `not_delivered`, `start_refused`. |
| `queued.run-result.reply.json` | The run's error names the folder, with `class: "permanent"` and `provider_code: "invalid_params"`. |
| `queued.session-head.reply.json`, `queued.run-finished.frame.json` | The head and end notification report the ending without its path. |
| `moved.{before,after}.session-head.reply.json` | The chat keeps its lineage and history version when another turn runs in its new folder. |
| `moved.{before,after}.session-read.reply.json` | The first page carries the same old messages and numbers. |

The refusals, the send and the result name the cause `folder_missing` with the folder.

To record a new set, set `THALAMUS_FOLLOWS_FOLDER_SAMPLES` to an absolute output
directory and run `cargo test --locked -p thalamus-harness-runner follows_folder`.
Check this set with `sha256sum -c SHA256SUMS` from this directory.
