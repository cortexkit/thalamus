# thalamus-budget-bodies-v3

What Thalamus sends to a budget owner that lists `budget-run-approval/v1`, whose approval can cover
a whole turn. v1 and v2 stay valid: an owner that doesn't list it gets the same bodies without the
two members that name the turn.

`requests.json` holds the bodies by name:

- `step`: the question before a main step of a turn. `run_id` is the run's own id: the same
  text as `payer_record.run_id` and as the `run_id` header of `turn_started` and `turn_ended`. It is
  not `turn_id`, which is made from the session and the run. It stays the same when the paused turn
  asks again, after a pause and after a restart.
- `release-of-an-ended-turn`: the hold goes back because the turn is over. `ended_run_id` names it.
  A hold that goes back while its turn goes on is released without this member, as in v1.
- `warm`: the question before a request that only keeps the prompt cache warm. It belongs to no
  turn, so it has no `run_id`, and `card: "never"` says that nobody is to be asked for it.

The ids are made up. All else is as sent, by the test
`budget_check_samples_of_an_owner_whose_approvals_cover_a_turn`. `THALAMUS_BUDGET_BODIES_WRITE=1`
writes the file anew.
