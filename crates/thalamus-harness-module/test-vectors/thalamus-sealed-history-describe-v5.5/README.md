# `role.describe` with and without sealed history

The answers of `role.describe` for OpenCode 2 sessions, recorded from the module.

| File | The deployment |
|---|---|
| `without-sealed-history.json` | doesn't keep sealed history. No chat goes to another runner or comes from one. |
| `with-sealed-history.json` | keeps sealed history (`closed_history.enabled`). |

What the second one adds:

- `sealed_history`: the store that this module writes, and the two that it reads. `broca` is Model Runner's. Since v3: `formats`, every format name that this module can read in each of them. `session.head` names what a chat needs, as `sealed_formats`.
- `harness_move.exports` and `harness_move.imports`: the harnesses whose chats go to another runner as a package, and those that take one.
- the pairs to Pi in `harness_move.within`, which exist only with sealed files.
- the operations of these moves, and the group `sealed_history`.

New since v5.4, in both answers: `service_tiers_by_provider`. It names for each provider which answer speeds can be asked for on which way to its models: Fast and Ultrafast for a ChatGPT sign-in and for an OpenAI API key, Fast for an Anthropic API key.

New since v5.3, in both answers: the group `scope_end_wait`. A run that waits while its scope has ended for good ends with the reason `scope_ended`, not before the scope's owner had a minute to come back.

New since v5.2, in both answers: the group `saved_output`. The whole text of a tool result that was cut is kept in a file for up to seven days, and the note in the result names it.

New since v5.1, in both answers: the groups `hook_plan_id`, `hook_structured`, `hooks_at_acceptance` and `pre_user_replace`. A module that the person allowed may replace text in their messages, and what the person allows or takes away counts from the moment the plan is accepted.

New since v5, in both answers: the group `stopped_reply`. The unfinished part of a stopped answer isn't kept, and the model never gets it.

New since v4, in both answers: the groups `run_awaits`, `held_calls`, `held_release` and `temperature`. Since v4 they also name the hook `post_tool` in `step_hooks`.

## Record again on Linux

```sh
mkdir -p "$PWD/target/describe"
THALAMUS_DESCRIBE_SAMPLE_DIR="$PWD/target/describe" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  without_sealed_history_a_move_id_is_an_unknown_member
```

Without the variable the test compares its answers with these files. Check the files with `sha256sum -c SHA256SUMS`.
