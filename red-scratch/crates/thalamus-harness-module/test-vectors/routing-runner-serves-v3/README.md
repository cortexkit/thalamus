# Routing runner declares its harnesses v3

`all-harnesses.json` is the exact `manifest.role_declarations["routing/v1"].runner` object from
the shipping HELLO, without a trailing newline. It supersedes the files of that object in
[`routing-pi-one-off-v1`](../routing-pi-one-off-v1) and
[`thalamus-antigravity-surfaces-v3`](../thalamus-antigravity-surfaces-v3): all four harnesses now
declare the same capabilities. New since those: Pi offers `one_off` (tasks without tools), and
Antigravity offers `output_cap` and `one_off`.

Its readers are the CortexKit service and AI Model Routing. HELLO names all four harnesses
before the deployment settings are known.

Record it on Linux with `THALAMUS_RECORD_ROUTING_RUNNER=<folder>` and the test
`routing_hello_runner_entry_bytes`.
