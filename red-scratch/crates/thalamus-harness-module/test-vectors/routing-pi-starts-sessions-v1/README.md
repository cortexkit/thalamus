# Routing declaration with Pi session starts

`all-harnesses.json` is the exact JSON of `manifest.role_declarations["routing/v1"].runner`
in the Linux Thalamus HELLO, with no enclosing frame or trailing newline. The only
change from `routing-harness-limits-v1/all-harnesses.json` is that
`harness_limits.pi.starts_sessions` is true. The HELLO describes build support before
deployment configuration is available. Starting a session from a send still requires
`pi.hosted_heads` in the deployment.

`wire::routing_tests::routing_hello_runner_entry_bytes` pins these bytes from the real
HELLO writer. The team that maintains the routing module must confirm that the running
routing module can decode this sample before this declaration ships. No session or
account data was used.
