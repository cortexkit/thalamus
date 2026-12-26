# Sends waiting for an account

These are runner replies from a stand-in host with a fixed clock. The previous
turn has already finished; the new message is queued, not a paused active run.
The recorded head replies use a fixed chat incarnation so they can be compared
between runs.

- `limit`: keep the pending receipt and show the plan limit. The wait's
  `next_ms` is the known reset. `head.waiting_send` gives the sender's ID and
  the same wait as the receipt.
- `sign_in`: the same message now needs a renewed sign-in. Offer the sign-in
  action rather than a countdown. Keep `since_ms` from the first wait. The
  account label is shown here as the owner sees it; other readers may not get it.
- `delivered`: the runner sent the message once the account was usable. Drop
  the waiting badge and follow the run if it hasn't ended yet.
- `expired`: the sender's own deadline passed. The runner did not send the
  message and will not retry it.
- `model_removed`: the runner will not retry. The run's error explains that the
  model is unavailable; the reader can offer to choose a model and send again.

`thalamus-plan-wait-v1` covers a different case: a turn that already started and
has to pause after hitting a plan limit.
