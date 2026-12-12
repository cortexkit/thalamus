# Tool loop run result — reader sample v2

This sample supersedes only `run-result-tool-loop.json` in `../output-limit-v1/`.
It records the current `tool_loop` message, which says that the same call
returned the same result 19 times and that the next call did not run. The guard
still refuses the 20th call before dispatch. The other v1 samples are unchanged.

The OpenCode 2 endpoint test
`tool_loop_refuses_the_twentieth_call_before_provider_dispatch` recorded this
`run.result` reply with `THALAMUS_RECORD_OUTPUT_LIMIT` set to the recording
directory. It uses a stand-in host and tool provider. No model step was stored
in the fixture, so the reply does not invent a `finish`.

Verify the sample with `sha256sum -c SHA256SUMS` from this directory.
