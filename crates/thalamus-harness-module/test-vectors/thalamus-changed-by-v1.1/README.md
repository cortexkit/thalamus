# A message that a module changed

What readers get of a message in which a module replaced a word, with the permission of the
person, recorded on Linux from one chat on each harness: the real OpenCode 2, Pi, Claude Code and
Antigravity, with stand-ins for the model, the tool's provider and the modules. Names and prompts
are made up, and nothing here is or looks like a real key.

The chat's plan names the module `key-guard` for the hook `pre_user` with the operation
`replace`, and `user_grants` has the person's permission for it. The person's message was
`… The key is <a made-up word>.` The module replaced that word with
`[taken-out-by-key-guard]` before anything was written. The word itself is in none of these
files. A second module, `reader`, is asked after it, changes nothing, and is named nowhere.

Each folder has the request and the answer of:

| File | What it shows |
| --- | --- |
| `session-read` | `session.read` with `include_display_facts`: `changed_by: ["key-guard"]` beside the message. |
| `session-history` | The same beside the raw entry. |
| `session-history-display` | The same in the message's display row. |
| `session-subscribe` | Every frame from the session's first event. `changed_by` stands in the message's `message_started` and `message_finished`. |
| `move-package` | The lines of a move package for another runner. `changed_by` stands in the entry's `facts`. |

`changed_by` lists the modules in the order in which they changed the message. A message that
nobody changed doesn't have the member, as every other message here. A reader that doesn't know
it can ignore it, except an importer of packages: `facts` are read strictly, so one built with
llm-runner before 0.10.72 refuses a package that has `changed_by`. A package without a changed
message is the same as before.

The files come from the tests `real_opencode2_a_word_that_a_module_took_out_is_nowhere`,
`real_pi_…`, `real_claude_code_…` and `real_antigravity_…` of `thalamus-harness-module`. To record
them again, name the hosts as for the other real-host tests, set `THALAMUS_RECORD_CHANGED_BY` to
an empty folder and run those four. Each writes a folder of its own with a copy of this README and
its own checksums; keep one of each. The recording machine's folders stand as `/recording/…`.

New against v1, which was never in a release: a live frame without an event leaves `event` out, as in
every other chat. In v1 it was `null`.

`SHA256SUMS` covers every other file here. This folder doesn't change once published. A later
recording belongs in a new folder.
