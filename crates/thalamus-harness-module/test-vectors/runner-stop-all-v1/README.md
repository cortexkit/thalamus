# runner-stop-all-v1

Samples of `session.stop_all` (llm-runner `stop_all`, §9.22) as Thalamus's OpenCode 2
and Pi heads answer it, for apps that show the person what "stop everything" stopped.
Each file is a JSON object: the request's params, and the reply.

- `full.json`: every provider answered. AFT stopped a background command;
  prefrontal-core paused a consult (resumable) and couldn't stop a worker, and says two
  more items were left out (`more`). Magic Context doesn't declare `stop-session/v1`,
  so it is listed `not_declared` and was never asked.
- `partial.json`: prefrontal-core gave no answer within the one 15-second budget and is
  listed `no_answer`; the others are as in `full.json`.
- `repeated-id.json`: the same `request_id` sent twice. The repeat is answered with the
  first reply, byte for byte, without asking any provider again or stopping work that
  started after the first request.

Provider `items` and `more` are passed through as each provider wrote them, unknown
kinds, outcomes and members included (`progress` in `full.json` is one). `runner.items`
lists work of the runner's own; these heads have none it can stop yet, so it is empty.

The samples are written by the runner's own tests
(`runner::tests_call_yield`), which check every reply against them. They are published:
never change a file here; publish a new set beside this one instead.
