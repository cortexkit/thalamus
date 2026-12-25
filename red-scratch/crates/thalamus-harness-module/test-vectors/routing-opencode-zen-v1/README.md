# routing-opencode-zen-v1

`all-harnesses.json` is Agent Runner's `routing/v1` runner entry exactly as its HELLO
carries it (a shipping build, all three harnesses), recorded by
`wire::routing_tests::routing_hello_runner_entry_bytes` with
`THALAMUS_RECORD_ROUTING_RUNNER`.

Against `routing-pi-limits-v1`, `harness_limits.opencode2` and the runner's
`standing_limits.explicit_providers` add `opencode` (OpenCode Zen), and
`harness_limits.opencode2` gains `exclude`: every Zen route the shared OpenCode 2 server
can't serve. The server sends Zen requests without a key (no sign-in plugin supplies one
on OpenCode 2), which only Zen's free models driven as OpenAI Chat Completions accept, so
the paid ones and the free ones on another driver are excluded. The list is generated
from models.dev's catalog.
