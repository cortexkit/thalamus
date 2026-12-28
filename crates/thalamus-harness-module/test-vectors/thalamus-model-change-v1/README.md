# Another model in a running turn

What a reader gets from Third-Party Harnesses while a running turn takes another model
(runner contract, the group `mid_run_model`). The programs are real. The conversation and
provider are synthetic. Each turn calls at least one tool. The choice is made while the first request is out, with
`model_from: "next_step"`.

The twelve folders `real_<program>_<case>` were recorded with the real programs and a stand-in
for the model's provider:

| Case | What happens |
|---|---|
| `takes_a_picked_model_at_its_next_request` | The second request goes to the picked model. |
| `refuses` | The picked model refuses, and the same request goes to the earlier model. |
| `takes_another_effort_at_its_next_request` (Pi: `thinking_level`) | Only the effort changes. |

Each folder has, in the order in which a reader sees them:

1. `1-session.model_change_costs.json`: the answer before the choice;
2. `2-session.head-waiting.json` and `3-run.status-waiting.json`: the choice waits for the
   next request;
3. `4-frames.json`: the subscription's frames of the turn from the choice on. Claude Code can
   rewrite its newest messages in the middle of a turn; the frames end with `display_gap` then,
   and a reader attaches again;
4. `5-session.head-after.json`, `6-run.status-after.json` and `7-session.history.json`, after
   the turn's end. Each assistant row of the tested turn names the model that wrote it.
   In Pi, the earlier `PROBE_DONE` reply at ordinal 3 predates the runner and has no model.
   Pi also keeps the refused request as an assistant row of the picked model without
   any part: no answer of that model.

`the_old_model_goes_on_after_a_refusal` comes from the runner's own test: `session.head` and
`run.status` while the turn goes on with the earlier model. `model_change.failed` has the time
and the causes until the turn ends, and the choice then counts from the next turn.

Record again with `THALAMUS_MODEL_CHANGE_SAMPLES=<folder>` and the tests `model_change` of the
module (they need the real programs) and of the runner. Shorten the folder suffix
`goes_on_with_the_earlier_model_when_the_picked_one_refuses` to `refuses` before
making the checksum file, to keep the paths short enough on Windows.
