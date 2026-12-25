# Routing declaration with tool-free Pi tasks

`all-harnesses.json` is the exact JSON of `manifest.role_declarations["routing/v1"].runner`
in the Linux Thalamus HELLO, with no enclosing frame or trailing newline. The only
change from `thalamus-antigravity-surfaces-v2/routing-hello-runner.json` is that
`harness_limits.pi.capabilities` adds `one_off`, because Pi now declares `no_tools`: a
session its first send starts with `tools: []` offers the model no tool. Routing may then
place a tool-free task in a Pi session it starts for that task alone, as it does on
OpenCode 2 and Claude Code, whose entries already carry the same word.

`wire::routing_tests::routing_hello_runner_entry_bytes` pins these bytes from the real
HELLO writer. No session or account data was used.
