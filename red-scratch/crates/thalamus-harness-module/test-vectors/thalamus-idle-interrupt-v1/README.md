# Idle interrupt send: first reply and turn receipt

`legacy-interrupt-on-idle.json` records one `session.send` with the legacy
`delivery: "interrupt"` on an idle session (an earlier turn ran and ended, and no run
is active), and the replies a reader gets for it afterwards. These are llm-runner
0.10.42 replies. With no run active there is nothing to interrupt, so the send starts
its own run, and the runner answers it like any other send that starts a run on an
idle session:

1. `send`: the first `session.send` reply is `pending` with the run's `run_id` and a
   `submission_id`, and no `delivered`. The runner gives this reply as soon as the send
   is durably recorded, before the host has the prompt.
2. `send_status_started`: once the prompt has landed and the run has started,
   `session.send_status` answers `active` with `delivered: {as: "turn", ref: R}`,
   where R is the send's run.
3. `send_repeated_started`: a repeated `session.send` with the same `send_id` and
   payload gives the same answer as step 2.
4. `send_status_ended` and `send_repeated_ended`: after the run ended, both answer
   `finished` and keep the same turn receipt.

Earlier builds handed an idle interrupt to the host before replying, and answered
its first reply `active` with no `delivered`, because the prompt had not landed yet.
Readers should expect the `pending` first reply recorded here.

The file is written exactly as the recording test produced it: a JSON object with
`about` and `steps`, each step naming the handler `method`, its `params` and its
`reply`. Recorded on Linux with the runner's in-memory stand-in host, which keeps
history the way an OpenCode 2 server does, using a synthetic prompt and no live
account or store:

```sh
THALAMUS_TURN_RECEIPT_SAMPLES="$PWD/target/turn-receipt-samples" \
  cargo test --locked -p thalamus-harness-runner \
  runner::tests::turn_receipt::an_idle_send_gets_a_turn_receipt_for_its_run -- --exact
```

`SHA256SUMS` pins this README and the sample; verify them with
`sha256sum -c SHA256SUMS` from this folder. This folder is immutable. Put any new
recording in a new versioned folder.
