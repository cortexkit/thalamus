# Routing runner harness limits v1

These are the exact JSON bytes of `manifest.role_declarations["routing/v1"].runner`
in a Thalamus HELLO. They omit the enclosing manifest and frame, with no trailing
newline. The declaration uses `cortexkit-role-routing` 0.7.38.

- `all-harnesses.json` is the production, build-wide declaration: OpenCode 2
  (the default), Pi, and Claude Code. HELLO precedes deployment configuration.
- `opencode2-only.json` is the same manifest builder and HELLO writer with only
  OpenCode 2 supplied to the builder. It is a fixture for subset handling, not
  what a production deployment with only OpenCode 2 configured sends.

Recorded on Linux from commit `767897f6f20587081ce9b45da85604bd7711ccbe`.
The recorder reads a HELLO frame from an in-memory connection and copies the
original byte range of the runner JSON object without reserializing it. To
reproduce, run from the repository root at that commit:

```sh
out=$(mktemp -d)
THALAMUS_RECORD_ROUTING_RUNNER="$out" cargo test --locked \
  -p thalamus-harness-module --features test-support --lib \
  wire::routing_tests::routing_hello_runner_entry_bytes -- --exact
(cd "$out" && sha256sum all-harnesses.json opencode2-only.json)
```

Verify the checked-in payloads with `sha256sum -c SHA256SUMS` in this directory.
