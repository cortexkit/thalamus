# Personal app notices, version 1

The module sends `notice.request.json` on an open app's route. `message_id` stays
the same when that request is repeated. The example is allowed to start a turn;
when a notice is only steering a turn already in progress, `start` is `false`.

- `in`: OpenCode has admitted the notice to its inbox.
- `handed`: Pi has taken the notice. The module waits for its journal entry.
- `later`: The app didn't take it. For example, a staged undo would discard it.
- `gone`: There is no such chat in the app.

Replies here are the app's bare result objects. From this directory use
`sha256sum -c SHA256SUMS` to verify the examples.
