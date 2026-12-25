# thalamus-import-opencode1-v3

Importing a chat from a store that only OpenCode 1 has opened, as in
`thalamus-import-opencode1-v2`, for a chat whose first prompt OpenCode 2 stores nothing of.
Requests, replies and refusals have the same shape as in v1 and v2, and both stay valid. The
bodies were recorded from Thalamus's own handlers, with a made-up store and a stand-in for
OpenCode 2's converter.

## What differs from v2

Magic Context's plugin for OpenCode 1 set its marker on one of the person's own messages and
wrote its summary as the answer to it. Older releases of the plugin gave that answer no time of
completion. OpenCode 2 takes such a pair for an unfinished compaction and stores neither of the
two. So the person's message was missing in the converted store, with its id, and nothing there
said that there had been one. Where it was the first prompt, the chat began with an answer.

Now the import finds such messages in OpenCode 1's own tables, which a converted store still
has, and brings each back as the person's message, with its own id, its text, its files and its
place in the chat. In this set it is `msg_ses_0a11b22c3ffeExample000001_000000_a`, the first
prompt of the first chat. The second prompt has a marker with a finished summary, as in v2.

| File | What it shows |
|---|---|
| `list-page.reply.json`, `install.reply.json` | The same as in v2, to the byte: four messages, the first one the person's first prompt. Before the change the list had three, and began with an answer. |
| `list-sources.reply.json` | `message_count` is 6, in v2 it is 5. For a store that only OpenCode 1 has opened, it counts every message in the store, so also the plugin's own two answers that hold the summaries. They don't come along. |
| `prepare-running.reply.json` | 6 messages are copied, in v2 it is 5, for the same reason. |

All other files are as in v1, whose README says what each one is and how to ask.

## Good to know

- The store at `location` isn't changed.
- In a store that OpenCode 2 has already converted, `message_count` leaves out the messages that
  OpenCode 2 stored nothing of. The chat's list and the imported chat have them.
- If the person undid a part of the chat in OpenCode 2, a message of that part stays out.
- Only a summary that begins with `[Compacted by magic-context` counts. A chat can have several
  such messages, and each comes back.

## Verify or record

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib import_record_opencode1_samples_v3
(cd crates/thalamus-harness-module/test-vectors/thalamus-import-opencode1-v3 && sha256sum -c SHA256SUMS)
```

`THALAMUS_TEST_IMPORT_OPENCODE1_V3_DIR` names a new folder to record into. Don't write over
this set.
