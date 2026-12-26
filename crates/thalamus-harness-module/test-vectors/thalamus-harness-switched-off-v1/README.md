# thalamus-harness-switched-off-v1

The rows of a program that the person switched off in the settings of Third-Party Harnesses.
Such a row has one more member, `"switched_off": true`. A row without the member is of a
program that is switched on. Nothing else about a row changes: the sets
`thalamus-harness-install-*` beside this one show every state it can have.

What an app does with it: no chat runs in such a program, whatever `state` says. So show the
switch and not only the state, and don't offer an install as the way out. An install still
works, and the program can be used once the person switches it on.

Recorded on Linux x86-64 from Thalamus's real `harness.status`, `harness.install` and
`harness.remove` wire handlers, with Claude Code switched off and the other three on. Each
case has a `.params.json` request and a `.reply.json` body, `{"result": ...}` of a RESPONSE
frame. Paths are written as if the test's folder were `/fixture`.

| Case | Operation | What it shows |
|---|---|---|
| `ready` | `harness.status` | The person's own Claude Code is there and works. |
| `installing` | `harness.status` | CortexKit is downloading one. |
| `install` | `harness.install` | The install starts although the program is switched off. |
| `install-ready` | `harness.install` | There is nothing to install. |
| `remove`, `remove-ready` | `harness.remove` | The row after a removal, without and with the person's own copy. |

A message to a chat of such a program is refused with this body, whatever the program's
state. `message` is a sentence for the person, with the program's name in it. A read that
only the running program can answer gets the same code and detail, and its sentence ends in
"to read this chat."

```json
{"code": "harness_broken",
 "message": "OpenCode is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses, then send your message again.",
 "detail": {"subject": {"harness": "opencode2"}, "cause": "switched_off"}}
```

`detail.subject.harness` is the name chats are stored under (`opencode2`), while the rows
say `opencode`.

Check the files, and that Thalamus still answers so:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib the_row_of_a_switched_off_program_says_so_in_every_answer
(cd crates/thalamus-harness-module/test-vectors/thalamus-harness-switched-off-v1 && sha256sum -c SHA256SUMS)
```

To record again, name a new folder in `THALAMUS_HARNESS_SWITCHED_OFF_VECTOR_OUTPUT`. Don't
write over this set: the apps' tests pin its files by their checksums.
