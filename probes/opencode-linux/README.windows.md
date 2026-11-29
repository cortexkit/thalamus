# Native OpenCode 2.4.2 on Windows

Run from the repository root in Git Bash. Stage the release before running the
probe. On an offline builder, pass the downloaded ZIP as the fetch script's
third argument; the same pinned SHA-256 is checked before extraction. Do not
commit the archive or the executable.

```sh
bash probes/opencode-linux/fetch-windows.sh target/opencode-win x64
python3 probes/opencode-linux/probe-windows-token.py target/opencode-win/opencode.exe
```

The probe launches `opencode serve` with a temporary profile and a fixture
plugin. It passes a Win32 pipe handle the same way the holder does: through the
process handle list, with just the handle number in `THALAMUS_BRIDGE_TOKEN_FD`.
The plugin tries Node's fd API first and, if that throws, repeats the read with
`ReadFile` from `bun:ffi`. The result reports counts or error names, never the
pipe contents. This probe needs native Windows Python and no Rust build.

On Windows, the test build can discover the OpenCode catalog, but the real
first-turn, restart and drain tests did not reach the model. Those tests are
gated while the token read is investigated. A `nodeError` alongside
`nativeReadSucceeded: true` and `nativeBytes: 64` would confirm the mismatch.
The catalog test does not prove that the plugin can forward a turn. The
shipping build still refuses Windows OpenCode hosting.
