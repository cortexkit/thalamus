# Routing declaration with Pi run limits

`all-harnesses.json` is the exact JSON of `manifest.role_declarations["routing/v1"].runner`
in the Linux Thalamus HELLO, with no enclosing frame or trailing newline. The only
change from `routing-pi-structured-v1/all-harnesses.json` is that
`harness_limits.pi.capabilities` adds `output_cap`, because Pi now declares
`max_output_tokens`: anthropic-auth lowers a request's `max_tokens` to the run's cap.
Pi still doesn't offer `one_off`, which lets routing place a tool-free task in a
session it starts for that task alone.

`wire::routing_tests::routing_hello_runner_entry_bytes` pins these bytes from the real
HELLO writer. The team that maintains the routing module must confirm that the running
routing module can decode this sample before this declaration ships. No session or
account data was used.
