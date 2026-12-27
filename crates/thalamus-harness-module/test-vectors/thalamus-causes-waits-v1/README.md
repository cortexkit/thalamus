# Causes of waiting turns and messages

Each JSON sample contains `run.status`, `session.send_status` and `session.head`
replies from a synthetic session with causes enabled. The examples cover a plan
reset (run and send), sign-in, a refused key, capacity, an open spending card, a
used-up spending limit, and a held chat. In the held chat the pending send also
has a stored plan wait, which is not the reason it is held.
Only the randomly allocated session incarnation is replaced with a fixed value.

The runner's own entry is first. A run with a legacy error carries the list in
`error.detail.causes`; otherwise the list is beside `state`. The head carries the
same run list in `last_run_causes`. Send causes are inside `send_awaits`, also in
`waiting_send.awaits` when the head shows that send. The spend-limit detail has
no extra fields.

To record into a writable directory from the workspace root:

```sh
THALAMUS_RECORD_CAUSES_WAITS="$PWD/target/causes-waits-record" \
  cargo test --locked -p thalamus-harness-runner runner_causes_waits
```

Without the environment variable, the same tests compare replies with these
files. Published samples are not regenerated in place.
