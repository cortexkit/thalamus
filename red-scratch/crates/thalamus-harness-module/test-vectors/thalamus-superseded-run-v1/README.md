# Superseded run

These llm-runner 0.10.30 samples record a run sealed as `interrupted` because the
OpenCode 2 session started the turn of a newer send and had no evidence of how
the earlier turn ended. The runner-specific reason `superseded_by_new_run` is
the same in `run.status` and the `run_finished` event from `session.subscribe`.

Recorded with a stand-in host, using synthetic prompts and no live account:

```sh
THALAMUS_SUPERSEDED_RUN_SAMPLES="$PWD/target/superseded-run-samples" \
  cargo test --locked -p thalamus-harness-runner \
  runner::tests_isolation::a_new_opencode2_run_seals_an_unexplained_earlier_run_before_its_start -- --exact
```
