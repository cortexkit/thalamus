# Routing declaration with Pi structured results

`all-harnesses.json` is the exact JSON of `manifest.role_declarations["routing/v1"].runner`
in the Linux Thalamus HELLO, with no enclosing frame or trailing newline. The only
change from `routing-pi-starts-sessions-v1/all-harnesses.json` is that
`harness_limits.pi.capabilities` adds `submit_tool` and `final_text`, because Pi now
declares `structured_output` for its send-started sessions. Pi heads registered with
`pi-head add` still refuse a structured send.

`wire::routing_tests::routing_hello_runner_entry_bytes` pins these bytes from the real
HELLO writer. The team that maintains the routing module must confirm that the running
routing module can decode this sample before this declaration ships. No session or
account data was used.
