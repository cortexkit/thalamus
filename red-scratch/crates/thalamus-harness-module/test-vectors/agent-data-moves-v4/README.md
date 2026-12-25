# Agent-data moves with registered session names (v4)

These are JSON wire bodies captured from successful moves of real OpenCode
2.4.3, Pi 1.7.0 and Claude Code 2.1.336 conversations using loopback model
fixtures. Each harness directory pairs a `*-request.json` body with the
corresponding reply body. `busy-idle` is the busy request after the source
conversation settles, before prepare.

The requests carry the session name registered for the head, not its hashed
reference. `prepare` echoes the name in `ref`. `sessionRef` in prepare, export
and import is the same hashed stream identifier throughout the move. Prepare's
`stream` names the module that writes the backup: `reserved:thalamus-harness`.

The ignored `real_*_move_with_registered_name_preserves_next_request` tests
record these bodies when `THALAMUS_TEST_AGENT_DATA_NAMED_MOVE_SAMPLES_DIR`
points to an output directory. Set up the three pinned hosts, build
`ck-thalamus-harness` with `--features test-support`, and point
`THALAMUS_TEST_HOLDER_IMAGE` at that binary so the tests can start the process
that runs the local harnesses. Check the published JSON bodies from this
directory with `sha256sum -c SHA256SUMS`.
