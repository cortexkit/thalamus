# Why a harness runs no model, v4

`serves` in the answer to `role.describe {"serves": true}` lists the models that each harness runs
now. Since llm-runner 0.10.83 `absent` stands beside the lists and says why a harness has none.

In all five files OpenCode is switched off, Claude Code and Antigravity run every model of their
provider, and only Pi differs:

| File | Pi's list | `absent.pi` | What happened |
|---|---|---|---|
| `not-installed.json` | empty | `not_installed` | No Pi is on the computer. |
| `broken.json` | empty | `broken` | A Pi is there and can't be used; `harness.status` says why. |
| `not-allowed.json` | empty | `not_allowed` | A company's settings keep CortexKit from running it. |
| `empty-without-a-reason.json` | empty | none | Pi runs, and no login fits a model of it. |
| `not-known-yet.json` | no member | none | Pi hasn't told its models yet. Keep the last list. |

`broken` and `not_allowed` are this module's own words. The contract keeps the words open: read
an unknown one as "no reason known". Each file has another `generation`, so a changed reason alone
counts as a new list.

Its readers are AI Model Routing and the apps' model pickers. Record it with
`THALAMUS_SERVES_ABSENT_VECTOR_OUTPUT=<folder>` and the test
`the_reasons_for_an_absent_harness_are_pinned`.
