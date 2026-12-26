# Why a harness has no served models, v4

Each file is the `serves` object of an opt-in `role.describe` reply, without a trailing
newline. OpenCode 2 is switched off in the settings in all of them, Claude Code and
Antigravity serve a provider, and only Pi changes. `absent` is always there, also when it is
empty: a reader knows by it that this version says why a list is empty.

| File | Pi |
|---|---|
| `empty-without-a-reason.json` | Runs, and no sign-in here fits it: an empty list, no reason. |
| `not-installed.json` | `not_installed`: no program is there. |
| `broken.json` | `broken`: a program is there that can't be used on this computer. The list is as empty as in `not-installed.json`; the reason and `generation` differ. |
| `not-allowed.json` | `not_allowed`: a company's settings on this computer keep CortexKit from running it. |
| `not-known-yet.json` | No entry at all, neither a list nor a reason. Routing keeps the last list that it had. |

The words are an open set. A reader that doesn't know one takes it as no reason known.

Record them again, to a folder of your own, with
`THALAMUS_SERVES_ABSENT_VECTOR_OUTPUT=<folder> cargo test --locked -p thalamus-harness-module
--features test-support --lib the_reasons_for_an_absent_harness_are_pinned`, and check them with
`sha256sum -c SHA256SUMS`.
