# A send's temperature, version 1

`session.send` with `generation.temperature` (`llm-runner` 0.10.69, group `temperature`), the
same on OpenCode 2, Pi, Claude Code and Antigravity.

- `refusals.json`: for each wrong value, the `generation` member as sent and the refusal of
  the send. Nothing is stored for such a send. A steer whose temperature isn't the one of the
  run it would join gets the same refusal.

An accepted send gets the same reply as one that names no temperature. The value holds for the run that the send
starts, and only for it. The runner sends the model the nearest value it takes, and none if
the model takes none or the request lets a Claude model think.

The test `each_harness_keeps_a_sends_temperature_with_its_run_and_refuses_a_wrong_one` compares
the file with what each harness answers. Verify it with `shasum -a 256 -c SHA256SUMS` from this
directory.
