# Causes for refused messages and ended runs

`cases.json` records the public replies with the cause switch on, using a stand-in
program and synthetic IDs. Each sample has the surfaces that can report that cause:

| Cause | Surfaces |
|---|---|
| `chat_elsewhere` | Refused `session.send` |
| `model_missing` | Refused `session.send` |
| `no_sign_in` | Refused `session.send` |
| `program_not_there` | Refused `session.send` |
| `cut_by_restart` | `run.status` and `turn_ended` |
| `no_account_fits` | `run.status` and `turn_ended`; the router's `fixture_account_refused` follows the runner's cause |
| `plan_used_up` | `run.status` and `turn_ended` |
| `provider_busy` | `run.status` and `turn_ended` |
| `provider_unreachable` | `run.status` and `turn_ended` |
| `too_much_attached` | `run.status` and `turn_ended` |

Run `cargo test --locked -p thalamus-harness-runner runner_causes_public_samples`
to compare the samples. Set `THALAMUS_RECORD_CAUSES` to the directory in which
to write `cases.json` instead.

`routing-inputs/` contains six spending refusals recorded by Model Routing, each
with and without its causes, alongside their original checksums. They are inputs,
not Thalamus replies. Each pair goes through the routing reader to check that
causes do not change the spending decision, the approval card or the reset time.
