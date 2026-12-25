# OpenCode 2 with the workers server off

These four artifacts were recorded by `off_mode_matches_the_legacy_heads_server_byte_for_byte`
on Linux from commit `076892ec9848`, with only the test harness and its capture hook
added. The runner sends once under a worker scope to a fresh store with no workers
server. A loopback stand-in responds to the OpenCode HTTP API; the module handles the
plugin's `/oc2/surface` request. A version-probe stub lets the launcher prepare the
real holder `LaunchSpec` for the original shared OpenCode 2 server without starting
the holder or OpenCode.

The test reads the session record from SQLite without re-encoding it, and reads
`roots.json` directly from disk. It serializes the plugin request and reply at the
module endpoint and captures the spec immediately before the holder would start.
It substitutes only the temporary directory and the random IDs that name the launch's
inventory entry and the session record's incarnation. It removes inherited environment
variables from the launch spec. The remaining bytes, including the full argument list
and digests, must match.
