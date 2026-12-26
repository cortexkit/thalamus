# thalamus-budget-bodies-v2

Three `budget.verdict` requests of one run, in the order in which Thalamus sends them, when the
person sets the first spending limit while the run is at work. v1 stays valid: it shows the
question of a run that has had its hold from the start.

`requests.json` holds the bodies by name:

- `without-a-hold`: a run on a sign-in that is paid by use has no hold. Before each main step it
  asks whether a limit applies by now, for no amount (`est_cost_nanos: 0`) and without `hold_id`.
  `request_id` is the id under which routing admitted the run.
- `on-the-new-hold`: the answer to the first one was `allow` with a hold. The same step is asked
  again on that hold at once, with a request id of its own.
- `next-step`: from then on the run is asked about like every run with a hold.

The request ids are made up. All else is as sent, by the test
`a_limit_set_in_the_middle_of_a_run_holds_from_its_next_step`. `THALAMUS_BUDGET_BODIES_WRITE=1`
writes the file anew.
