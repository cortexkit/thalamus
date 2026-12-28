# thalamus-model-change-costs-v1

What an app reads before it changes the model of a chat (`session.model_change_costs`, llm-runner
0.10.101, group `mid_run_model`). The bodies are recorded from the runner on a stand-in host. The
models, the run's id and the numbers are made up; `basis` is what the runner computes for that id. The
recorder pretty-prints the JSON.

| File | What it is |
|---|---|
| `request.json` | The request: the picked model with its effort. |
| `same-model.reply.json` | The picked model is the one that the turn uses. Nothing to ask. |
| `effort-costs-nothing.reply.json` | Another effort on a model that keeps its cache. Applied without asking, from the next step. |
| `effort-costs-the-cache.reply.json` | Another effort on a model that doesn't: the history is read anew. |
| `another-model.reply.json` | Another model in the middle of a turn. Applied now, it also loses the reasoning of the running turn. |
| `a-smaller-model.reply.json` | The new model has a smaller window, takes no pictures and doesn't have the picked effort. |
| `not-offered.reply.json` | The program doesn't offer the picked model. `causes` has the common form. |
| `a-cost-without-a-number.reply.json` | The history would be read anew, and the runner hasn't measured a request of this chat yet: `cache_lost` without `values`. |
| `costs-unknown.reply.json` | The runner can't tell what the change costs: `ask` is true and both lists are empty. |
| `no-turn-runs.reply.json` | No turn runs: no `run_id` and no `basis`, and `ask` is false. The change applies directly. |
| `turn-with-its-own-model.reply.json` | A turn runs whose message named its model. It keeps it, so there is nothing to choose. |

`ask` alone decides whether the app opens its window. It can be true with an empty list: then the
runner couldn't find something out. A code that an app doesn't know is passed over.

To compare the live answers with these files and check the sums, from the repository root:

```sh
cargo test --locked -p thalamus-harness-runner the_published_samples_are_what_the_cost_read_answers
```
