# thalamus-model-unavailable-v1.1

What readers see when no turn can run on the model of a message (llm-runner 0.10.83, §9.7, §12.1
and §12.2). The bodies are recorded from the runner on a stand-in host with a fixed clock. The
provider, the model and the words are made up, and no vault, login or real host is used. The
recorder pretty-prints the JSON.

| File | What it is |
|---|---|
| `send-provider-not-signed-in.json` | `session.send`: the credential vault holds no active key or sign-in for the model's provider. |
| `send-model-unknown.json` | `session.send`: the host doesn't have the model. |
| `run-status-provider-not-signed-in.json` | `run.status` of a message that was accepted behind a running turn. When its own turn came, the sign-in was gone. |
| `run-status-model-unknown.json` | The same for a model that was gone by then. |
| `send-status-provider-not-signed-in.json`, `send-status-model-unknown.json` | `session.send_status` of these two messages: `not_delivered` with the reason `start_refused`. |
| `plan-unsupported-model.json` | `session.send` that creates a session, with a plan whose model has no sign-in. A plan that is being admitted keeps this refusal in both cases. |

A refusal is the body of an ERROR frame. Nothing is recorded for a refused message, so the same
request, with the same `send_id`, goes out once there is a sign-in or the model is back. The run
of an accepted message ended before anything reached the host, so it was never billed. After
`start_refused` a caller sends the words again, as a new message, once what the run's error names
has changed.

`message` is a sentence for the person. Readers decide by `code` and `provider_code`, and take
the provider and the model from `detail`. `model` can be missing beside
`provider_not_signed_in` in other runners' answers.

To compare the live bodies with these files and check the sums, from the repository root:

```sh
cargo test --locked -p thalamus-harness-runner the_published_samples_are_what_the_runner_answers
(cd crates/thalamus-harness-module/test-vectors/thalamus-model-unavailable-v1.1 && sha256sum -c SHA256SUMS)
```

To record a new set, name a new folder in `THALAMUS_MODEL_UNAVAILABLE_SAMPLES` and run the same
test. Don't write over this set.

v1 had the same files without the two `send-status` ones, and was never published: the message
read as finished then, and only its run said why.
